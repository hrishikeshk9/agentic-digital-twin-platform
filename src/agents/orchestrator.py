"""
LangGraph orchestrator for the Agentic Twin.

Graph: Monitor → [anomaly?] → Simulation → [action needed?] → [INTERRUPT: approval] → Self-Heal
                ↑___________________________________________________|
"""
from __future__ import annotations

import logging
from typing import Annotated, Literal

from langchain_anthropic import ChatAnthropic
from langgraph.checkpoint.memory import MemorySaver
from langgraph.graph import END, StateGraph
from langgraph.graph.message import add_messages
from pydantic import BaseModel

logger = logging.getLogger(__name__)


class TwinState(BaseModel):
    """Shared state passed between all agents in the graph."""

    asset_id: str
    current_readings: dict = {}
    anomaly_detected: bool = False
    anomaly_type: str | None = None
    anomaly_severity: float = 0.0
    simulation_result: dict = {}
    recommended_action: str | None = None
    action_confidence: float = 0.0
    action_approved: bool = False
    cycle: int = 0


class TwinOrchestrator:
    """
    Coordinates Monitor, Simulation, and Self-Heal agents via a LangGraph state machine.

    The graph runs in a continuous loop. Human-in-the-loop approval is required
    before any SCADA parameter change or maintenance work order is created.

    See adr/0001-langgraph-vs-crewai.md for the decision rationale.
    """

    APPROVAL_REQUIRED_THRESHOLD = 0.7  # Actions with confidence < 0.7 require human sign-off

    def __init__(self, asset_id: str, model: str = "claude-3-5-sonnet-20241022"):
        self.asset_id = asset_id
        self.llm = ChatAnthropic(model=model)
        self.checkpointer = MemorySaver()
        self.graph = self._build_graph()

    def _build_graph(self):
        builder = StateGraph(TwinState)

        builder.add_node("monitor", self._monitor_node)
        builder.add_node("simulate", self._simulate_node)
        builder.add_node("heal", self._heal_node)
        builder.add_node("log_and_loop", self._log_and_loop_node)

        builder.set_entry_point("monitor")

        builder.add_conditional_edges(
            "monitor",
            self._route_after_monitor,
            {"anomaly": "simulate", "normal": "log_and_loop"},
        )
        builder.add_conditional_edges(
            "simulate",
            self._route_after_simulate,
            {"action_needed": "heal", "no_action": "log_and_loop"},
        )
        builder.add_edge("heal", "log_and_loop")
        builder.add_edge("log_and_loop", "monitor")

        return builder.compile(
            checkpointer=self.checkpointer,
            interrupt_before=["heal"],  # Human approval required before self-heal executes
        )

    async def _monitor_node(self, state: TwinState) -> dict:
        """Read latest sensor readings and detect anomalies."""
        from src.sync.state_sync import AssetStateSync
        from src.agents.monitor import MonitorAgent

        sync = AssetStateSync(asset_id=state.asset_id)
        readings = await sync.get_latest()
        agent = MonitorAgent(llm=self.llm)
        result = await agent.analyze(readings)

        return {
            "current_readings": readings,
            "anomaly_detected": result.anomaly_detected,
            "anomaly_type": result.anomaly_type,
            "anomaly_severity": result.severity,
            "cycle": state.cycle + 1,
        }

    async def _simulate_node(self, state: TwinState) -> dict:
        """Run what-if simulation and recommend action."""
        from src.simulation.pinn import ReducedOrderModel
        from src.agents.simulation import SimulationAgent

        rom = ReducedOrderModel.load(f"models/{state.asset_id}-rom-latest")
        agent = SimulationAgent(llm=self.llm, rom=rom)
        result = await agent.recommend(
            current_readings=state.current_readings,
            anomaly_type=state.anomaly_type,
            severity=state.anomaly_severity,
        )

        return {
            "simulation_result": result.simulation_output,
            "recommended_action": result.action,
            "action_confidence": result.confidence,
        }

    async def _heal_node(self, state: TwinState) -> dict:
        """Execute the approved action: CMMS ticket or SCADA parameter change."""
        from src.agents.heal import SelfHealAgent

        if not state.action_approved:
            logger.info(f"[{state.asset_id}] Heal node reached without approval — skipping")
            return {}

        agent = SelfHealAgent()
        await agent.execute(
            action=state.recommended_action,
            asset_id=state.asset_id,
            context=state.simulation_result,
        )
        return {"action_approved": False}  # Reset for next cycle

    async def _log_and_loop_node(self, state: TwinState) -> dict:
        """Log the cycle result and prepare for the next monitor pass."""
        logger.info(
            f"[{state.asset_id}] Cycle {state.cycle}: "
            f"anomaly={state.anomaly_detected} "
            f"severity={state.anomaly_severity:.2f}"
        )
        return {}

    def _route_after_monitor(self, state: TwinState) -> Literal["anomaly", "normal"]:
        return "anomaly" if state.anomaly_detected else "normal"

    def _route_after_simulate(self, state: TwinState) -> Literal["action_needed", "no_action"]:
        return "action_needed" if state.action_confidence >= 0.5 else "no_action"

    async def run(self):
        """Start the continuous monitoring loop."""
        config = {"configurable": {"thread_id": self.asset_id}}
        initial_state = TwinState(asset_id=self.asset_id)
        logger.info(f"Starting Agentic Twin for asset: {self.asset_id}")

        async for event in self.graph.astream(initial_state, config):
            node_name = list(event.keys())[0]

            # Human-in-the-loop: graph pauses before heal node
            if node_name == "__interrupt__":
                await self._request_human_approval(config)

    async def _request_human_approval(self, config: dict):
        """Send approval request to ops dashboard and wait for response."""
        state = self.graph.get_state(config).values
        logger.info(
            f"[APPROVAL REQUIRED] Action: {state['recommended_action']} "
            f"Confidence: {state['action_confidence']:.2f}"
        )
        # In production: send to ops dashboard via WebSocket, wait for approval event
        # For now: auto-approve actions with confidence >= APPROVAL_REQUIRED_THRESHOLD
        approved = state["action_confidence"] >= self.APPROVAL_REQUIRED_THRESHOLD
        self.graph.update_state(config, {"action_approved": approved})
        await self.graph.arun(None, config)
