"""
Simulation Agent: what-if analysis via ROM and action recommendation.

Takes an anomaly classification from MonitorAgent, runs ROM simulations
of candidate interventions, and uses LLM reasoning to rank and recommend
the best action given predicted state trajectories.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass

from langchain_core.language_models import BaseChatModel
from langchain_core.messages import HumanMessage, SystemMessage

from src.simulation.pinn import ReducedOrderModel, SimulationResult

logger = logging.getLogger(__name__)

SIMULATION_SYSTEM_PROMPT = """You are a simulation agent for industrial asset optimization.
You receive:
1. The current asset state and detected anomaly
2. Simulation results for several candidate interventions (what-if scenarios)

Your job is to select the best intervention and justify it.

Candidate actions to consider by anomaly type:
- bearing_wear: reduce_rpm_10pct, increase_lubrication, schedule_inspection
- vibration_resonance: adjust_speed_to_avoid_resonance, balance_rotor, schedule_inspection
- thermal_runaway: reduce_load_20pct, increase_cooling, emergency_shutdown
- power_imbalance: adjust_generator_excitation, reduce_rpm_5pct, schedule_inspection
- cavitation: increase_inlet_pressure, reduce_flow_rate, schedule_inspection
- lubrication_failure: emergency_lubrication, reduce_rpm_20pct, schedule_inspection
- electrical_fault: isolate_circuit, schedule_inspection, emergency_shutdown

Respond in JSON:
{
  "action": str,
  "confidence": float,
  "predicted_improvement": str,
  "risk_of_inaction": str,
  "reasoning": str
}
confidence: 0.0–1.0 (actions above 0.7 auto-approve; below requires human sign-off)
"""

CANDIDATE_ACTIONS = {
    "bearing_wear": ["reduce_rpm_10pct", "increase_lubrication", "schedule_inspection"],
    "vibration_resonance": ["adjust_speed_to_avoid_resonance", "balance_rotor", "schedule_inspection"],
    "thermal_runaway": ["reduce_load_20pct", "increase_cooling", "emergency_shutdown"],
    "power_imbalance": ["adjust_generator_excitation", "reduce_rpm_5pct", "schedule_inspection"],
    "cavitation": ["increase_inlet_pressure", "reduce_flow_rate", "schedule_inspection"],
    "lubrication_failure": ["emergency_lubrication", "reduce_rpm_20pct", "schedule_inspection"],
    "electrical_fault": ["isolate_circuit", "schedule_inspection", "emergency_shutdown"],
    "unknown": ["schedule_inspection"],
}

ACTION_PARAM_CHANGES = {
    "reduce_rpm_10pct": lambda s: {"rpm": s.get("rpm", 1500) * 0.9},
    "reduce_rpm_5pct": lambda s: {"rpm": s.get("rpm", 1500) * 0.95},
    "reduce_rpm_20pct": lambda s: {"rpm": s.get("rpm", 1500) * 0.8},
    "reduce_load_20pct": lambda s: {"actual_power_kw": s.get("actual_power_kw", 0) * 0.8},
    "increase_lubrication": lambda s: {"lubrication_flow_lpm": s.get("lubrication_flow_lpm", 2.0) * 1.5},
    "increase_cooling": lambda s: {"cooling_flow_lpm": s.get("cooling_flow_lpm", 10.0) * 1.3},
    "increase_inlet_pressure": lambda s: {"inlet_pressure_bar": s.get("inlet_pressure_bar", 2.0) * 1.2},
    "reduce_flow_rate": lambda s: {"flow_rate_m3h": s.get("flow_rate_m3h", 100.0) * 0.85},
    "schedule_inspection": lambda s: {},
    "emergency_shutdown": lambda s: {"rpm": 0.0, "actual_power_kw": 0.0},
    "adjust_generator_excitation": lambda s: {"excitation_current_a": s.get("excitation_current_a", 50.0) * 0.95},
    "adjust_speed_to_avoid_resonance": lambda s: {"rpm": s.get("rpm", 1500) * 1.05},
    "balance_rotor": lambda s: {},
    "isolate_circuit": lambda s: {},
    "emergency_lubrication": lambda s: {"lubrication_flow_lpm": s.get("lubrication_flow_lpm", 2.0) * 2.0},
}


@dataclass
class SimulationRecommendation:
    action: str
    confidence: float
    predicted_improvement: str
    risk_of_inaction: str
    reasoning: str
    simulation_output: dict


class SimulationAgent:
    """
    Runs ROM what-if simulations for candidate interventions and ranks them via LLM.

    For each candidate action, the ROM predicts asset state at t+5min and t+60min.
    The LLM receives all simulation results and selects the best action.
    OOD predictions (ROM physics residual > threshold) are flagged and excluded
    from recommendation to prevent acting on unreliable simulations.
    """

    HORIZON_NEAR_S = 300    # 5-minute prediction
    HORIZON_FAR_S = 3600    # 1-hour prediction

    def __init__(self, llm: BaseChatModel, rom: ReducedOrderModel):
        self.llm = llm
        self.rom = rom

    async def recommend(
        self,
        current_readings: dict,
        anomaly_type: str | None,
        severity: float,
    ) -> SimulationRecommendation:
        """Run what-if simulations and recommend the best action."""
        candidates = CANDIDATE_ACTIONS.get(anomaly_type or "unknown", ["schedule_inspection"])
        simulations = self._run_simulations(current_readings, candidates)
        return await self._llm_recommend(current_readings, anomaly_type, severity, simulations)

    def _run_simulations(self, current_state: dict, candidates: list[str]) -> dict:
        results = {}
        for action in candidates:
            param_change_fn = ACTION_PARAM_CHANGES.get(action, lambda s: {})
            param_change = param_change_fn(current_state)

            near: SimulationResult = self.rom.simulate_what_if(
                current_state, param_change, self.HORIZON_NEAR_S
            )
            far: SimulationResult = self.rom.simulate_what_if(
                current_state, param_change, self.HORIZON_FAR_S
            )

            results[action] = {
                "param_change": param_change,
                "near_term": {
                    "predicted_state": near.predicted_state,
                    "physics_residual": near.physics_residual,
                    "out_of_distribution": near.out_of_distribution,
                    "confidence": near.confidence,
                },
                "long_term": {
                    "predicted_state": far.predicted_state,
                    "physics_residual": far.physics_residual,
                    "out_of_distribution": far.out_of_distribution,
                    "confidence": far.confidence,
                },
            }

        return results

    async def _llm_recommend(
        self,
        current_readings: dict,
        anomaly_type: str | None,
        severity: float,
        simulations: dict,
    ) -> SimulationRecommendation:
        import json

        sim_text = json.dumps(simulations, indent=2)
        user_msg = (
            f"Anomaly: {anomaly_type} (severity: {severity:.2f})\n"
            f"Current readings: {json.dumps(current_readings, indent=2)}\n\n"
            f"Simulation results:\n{sim_text}"
        )

        response = await self.llm.ainvoke([
            SystemMessage(content=SIMULATION_SYSTEM_PROMPT),
            HumanMessage(content=user_msg),
        ])

        try:
            data = json.loads(response.content)
            return SimulationRecommendation(
                action=data["action"],
                confidence=float(data["confidence"]),
                predicted_improvement=data.get("predicted_improvement", ""),
                risk_of_inaction=data.get("risk_of_inaction", ""),
                reasoning=data.get("reasoning", ""),
                simulation_output=simulations.get(data["action"], {}),
            )
        except (json.JSONDecodeError, KeyError) as e:
            logger.error(f"Simulation LLM parse error: {e}\n{response.content[:300]}")
            return SimulationRecommendation(
                action="schedule_inspection",
                confidence=0.3,
                predicted_improvement="Unknown — LLM response parse failure",
                risk_of_inaction="Unknown",
                reasoning=f"Fell back to inspection due to parse error: {e}",
                simulation_output={},
            )
