"""
Monitor Agent: anomaly detection on live sensor readings.

Uses an LLM to classify anomaly type and severity when statistical thresholds
are exceeded. Statistical pre-filter avoids LLM calls on normal readings —
reduces cost ~90% in production (most cycles are normal).
"""
from __future__ import annotations

import logging
from dataclasses import dataclass

from langchain_core.language_models import BaseChatModel
from langchain_core.messages import HumanMessage, SystemMessage

logger = logging.getLogger(__name__)

MONITOR_SYSTEM_PROMPT = """You are a diagnostic agent for industrial asset monitoring.
Given sensor readings from a turbine or compressor, identify whether an anomaly exists,
classify its type, and estimate severity 0.0–1.0.

Respond in JSON:
{"anomaly_detected": bool, "anomaly_type": str|null, "severity": float, "reasoning": str}

Anomaly types: bearing_wear, vibration_resonance, thermal_runaway, power_imbalance,
               cavitation, lubrication_failure, electrical_fault, unknown
Severity: 0.0=normal, 0.3=watch, 0.6=warning, 0.9=critical
"""

# Statistical thresholds — LLM is only called when at least one is breached
THRESHOLDS = {
    "vibration_mm_s": 7.1,   # ISO 10816-3: alarm limit for large machines
    "bearing_temp_c": 95.0,  # Common bearing alarm limit
    "power_deviation_pct": 15.0,
}


@dataclass
class MonitorResult:
    anomaly_detected: bool
    anomaly_type: str | None
    severity: float
    reasoning: str


class MonitorAgent:
    """
    Two-stage anomaly detection: statistical pre-filter → LLM classification.

    The statistical pre-filter uses domain thresholds from ISO 10816-3 and
    vendor-specific limits. Only readings that exceed at least one threshold
    incur an LLM call. This keeps inference costs manageable in production
    (typical turbine: ~50k readings/hour, <2% exceed thresholds).
    """

    def __init__(self, llm: BaseChatModel):
        self.llm = llm

    async def analyze(self, readings: dict) -> MonitorResult:
        """Analyze a snapshot of sensor readings for anomalies."""
        if not self._exceeds_any_threshold(readings):
            return MonitorResult(
                anomaly_detected=False,
                anomaly_type=None,
                severity=0.0,
                reasoning="All readings within normal thresholds — LLM call skipped",
            )

        return await self._llm_classify(readings)

    def _exceeds_any_threshold(self, readings: dict) -> bool:
        vibration = readings.get("vibration_mm_s", 0.0)
        bearing_temp = readings.get("bearing_temp_c", 0.0)
        rated_power = readings.get("rated_power_kw", 1.0)
        actual_power = readings.get("actual_power_kw", 0.0)
        power_deviation = abs(actual_power - rated_power) / max(rated_power, 1) * 100

        return (
            vibration > THRESHOLDS["vibration_mm_s"]
            or bearing_temp > THRESHOLDS["bearing_temp_c"]
            or power_deviation > THRESHOLDS["power_deviation_pct"]
        )

    async def _llm_classify(self, readings: dict) -> MonitorResult:
        readings_text = "\n".join(f"  {k}: {v}" for k, v in readings.items())
        user_msg = f"Sensor readings:\n{readings_text}"

        response = await self.llm.ainvoke([
            SystemMessage(content=MONITOR_SYSTEM_PROMPT),
            HumanMessage(content=user_msg),
        ])

        import json
        try:
            data = json.loads(response.content)
            return MonitorResult(
                anomaly_detected=data["anomaly_detected"],
                anomaly_type=data.get("anomaly_type"),
                severity=float(data.get("severity", 0.0)),
                reasoning=data.get("reasoning", ""),
            )
        except (json.JSONDecodeError, KeyError) as e:
            logger.error(f"Failed to parse monitor LLM response: {e}\n{response.content}")
            # Safe default: flag as anomaly for human review rather than silently miss it
            return MonitorResult(
                anomaly_detected=True,
                anomaly_type="unknown",
                severity=0.5,
                reasoning=f"LLM response parse error — flagged for human review: {response.content[:200]}",
            )
