"""
Self-Heal Agent: executes approved actions via CMMS and SCADA integrations.

Two action categories:
  - SCADA parameter changes: direct setpoint writes (requires sub-second latency)
  - CMMS work orders: create maintenance ticket in asset management system

All executions are written to an immutable audit log before the action fires.
If the action fails, the audit log records the failure — never silently swallowed.
"""
from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass, field
from enum import Enum
from uuid import uuid4

logger = logging.getLogger(__name__)


class ActionCategory(str, Enum):
    SCADA = "scada"       # Direct parameter change to running asset
    CMMS = "cmms"         # Maintenance work order
    NOTIFY = "notify"     # Alert only, no physical change


# Maps action names to their category and SCADA register / CMMS priority
ACTION_REGISTRY: dict[str, dict] = {
    "reduce_rpm_10pct":                  {"category": ActionCategory.SCADA, "register": "RPM_SETPOINT", "delta_pct": -10},
    "reduce_rpm_5pct":                   {"category": ActionCategory.SCADA, "register": "RPM_SETPOINT", "delta_pct": -5},
    "reduce_rpm_20pct":                  {"category": ActionCategory.SCADA, "register": "RPM_SETPOINT", "delta_pct": -20},
    "reduce_load_20pct":                 {"category": ActionCategory.SCADA, "register": "LOAD_SETPOINT", "delta_pct": -20},
    "increase_lubrication":              {"category": ActionCategory.SCADA, "register": "LUBE_FLOW_SETPOINT", "delta_pct": 50},
    "emergency_lubrication":             {"category": ActionCategory.SCADA, "register": "LUBE_FLOW_SETPOINT", "delta_pct": 100},
    "increase_cooling":                  {"category": ActionCategory.SCADA, "register": "COOLING_FLOW_SETPOINT", "delta_pct": 30},
    "increase_inlet_pressure":           {"category": ActionCategory.SCADA, "register": "INLET_PRESSURE_SETPOINT", "delta_pct": 20},
    "reduce_flow_rate":                  {"category": ActionCategory.SCADA, "register": "FLOW_SETPOINT", "delta_pct": -15},
    "adjust_generator_excitation":       {"category": ActionCategory.SCADA, "register": "EXCITATION_SETPOINT", "delta_pct": -5},
    "adjust_speed_to_avoid_resonance":   {"category": ActionCategory.SCADA, "register": "RPM_SETPOINT", "delta_pct": 5},
    "emergency_shutdown":                {"category": ActionCategory.SCADA, "register": "SHUTDOWN_CMD", "delta_pct": None},
    "isolate_circuit":                   {"category": ActionCategory.SCADA, "register": "CIRCUIT_BREAKER_CMD", "delta_pct": None},
    "schedule_inspection":               {"category": ActionCategory.CMMS, "priority": "P2"},
    "balance_rotor":                     {"category": ActionCategory.CMMS, "priority": "P1"},
}


@dataclass
class ActionResult:
    action_id: str
    action: str
    asset_id: str
    success: bool
    error: str | None = None
    scada_response: dict = field(default_factory=dict)
    cmms_ticket_id: str | None = None
    executed_at_ms: int = field(default_factory=lambda: int(time.time() * 1000))


class SelfHealAgent:
    """
    Executes approved remediation actions.

    Execution flow:
    1. Write audit log entry (before action fires)
    2. Route to SCADA writer or CMMS client based on action category
    3. Write audit log result (success or failure)
    4. Never raise — always return ActionResult so the orchestrator can log/alert

    SCADA writes use OPC-UA (via asyncua) in production. CMMS uses REST API
    to IBM Maximo or SAP PM. Both are injected as dependencies for testability.
    """

    def __init__(
        self,
        scada_client=None,
        cmms_client=None,
        audit_log=None,
    ):
        # Injected in production; defaults to stub implementations
        self._scada = scada_client or _StubSCADAClient()
        self._cmms = cmms_client or _StubCMMSClient()
        self._audit = audit_log or _StubAuditLog()

    async def execute(
        self,
        action: str,
        asset_id: str,
        context: dict,
    ) -> ActionResult:
        """Execute a single approved remediation action."""
        action_id = str(uuid4())
        spec = ACTION_REGISTRY.get(action)

        if spec is None:
            logger.error(f"Unknown action '{action}' for asset {asset_id}")
            return ActionResult(
                action_id=action_id,
                action=action,
                asset_id=asset_id,
                success=False,
                error=f"Action '{action}' not in registry",
            )

        await self._audit.write({
            "action_id": action_id,
            "action": action,
            "asset_id": asset_id,
            "context": context,
            "status": "executing",
            "timestamp_ms": int(time.time() * 1000),
        })

        try:
            if spec["category"] == ActionCategory.SCADA:
                result = await self._execute_scada(action_id, action, asset_id, spec, context)
            elif spec["category"] == ActionCategory.CMMS:
                result = await self._execute_cmms(action_id, action, asset_id, spec, context)
            else:
                result = ActionResult(
                    action_id=action_id, action=action, asset_id=asset_id, success=True
                )

            await self._audit.write({
                "action_id": action_id,
                "status": "completed" if result.success else "failed",
                "error": result.error,
                "timestamp_ms": int(time.time() * 1000),
            })
            return result

        except Exception as e:
            logger.exception(f"SelfHeal execute error for {action} on {asset_id}")
            await self._audit.write({
                "action_id": action_id,
                "status": "error",
                "error": str(e),
                "timestamp_ms": int(time.time() * 1000),
            })
            return ActionResult(
                action_id=action_id,
                action=action,
                asset_id=asset_id,
                success=False,
                error=str(e),
            )

    async def _execute_scada(
        self, action_id: str, action: str, asset_id: str, spec: dict, context: dict
    ) -> ActionResult:
        register = spec["register"]
        delta_pct = spec.get("delta_pct")

        response = await self._scada.write_register(
            asset_id=asset_id,
            register=register,
            delta_pct=delta_pct,
        )
        logger.info(f"[{asset_id}] SCADA write: {register} delta={delta_pct}% → {response}")
        return ActionResult(
            action_id=action_id,
            action=action,
            asset_id=asset_id,
            success=response.get("success", False),
            scada_response=response,
        )

    async def _execute_cmms(
        self, action_id: str, action: str, asset_id: str, spec: dict, context: dict
    ) -> ActionResult:
        ticket_id = await self._cmms.create_work_order(
            asset_id=asset_id,
            action=action,
            priority=spec.get("priority", "P2"),
            context=context,
        )
        logger.info(f"[{asset_id}] CMMS work order created: {ticket_id}")
        return ActionResult(
            action_id=action_id,
            action=action,
            asset_id=asset_id,
            success=True,
            cmms_ticket_id=ticket_id,
        )


# ─── Stub implementations for local dev / testing ───────────────────────────

class _StubSCADAClient:
    async def write_register(self, asset_id: str, register: str, delta_pct) -> dict:
        logger.warning(f"[STUB SCADA] {asset_id}: {register} delta={delta_pct}%")
        await asyncio.sleep(0.01)
        return {"success": True, "stub": True}


class _StubCMMSClient:
    async def create_work_order(self, asset_id: str, action: str, priority: str, context: dict) -> str:
        ticket_id = f"WO-STUB-{int(time.time())}"
        logger.warning(f"[STUB CMMS] {asset_id}: {action} priority={priority} → {ticket_id}")
        await asyncio.sleep(0.01)
        return ticket_id


class _StubAuditLog:
    async def write(self, entry: dict):
        logger.debug(f"[STUB AUDIT] {entry}")
