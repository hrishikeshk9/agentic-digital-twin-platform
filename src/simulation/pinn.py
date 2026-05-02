"""
Physics-Informed Neural Network (PINN) + Reduced-Order Model (ROM) for twin simulation.

PINN: neural net trained with physics constraints in the loss function.
ROM: lightweight surrogate distilled from the PINN for real-time inference.

See adr/0002-pinn-vs-ml-only.md for the decision rationale.
"""
from __future__ import annotations

import time
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import torch
import torch.nn as nn


@dataclass
class SimulationResult:
    predicted_state: dict
    horizon_seconds: int
    physics_residual: float  # How much the prediction violates physics constraints
    confidence: float        # 1 - normalized physics_residual
    inference_ms: float
    out_of_distribution: bool  # True if physics_residual exceeds threshold


class PhysicsConstraints:
    """
    Base class for asset-specific physics equations.

    Subclass this per asset type (turbine, compressor, heat exchanger).
    The PINN embeds these as additional loss terms during training.
    """

    def residual(self, state: torch.Tensor, params: torch.Tensor) -> torch.Tensor:
        """
        Compute the physics equation residual for a predicted state.

        Returns a scalar tensor. 0.0 = perfectly satisfies physics.
        Non-zero = violation magnitude.

        Example for a thermal system: residual = |dT/dt - (Q_in - Q_out) / (m * c_p)|
        """
        raise NotImplementedError


class TurbinePhysicsConstraints(PhysicsConstraints):
    """
    Simplified turbine physics constraints.

    Enforces: power conservation, bearing temperature thermodynamics,
    and vibration-speed relationship.
    """

    def residual(self, state: torch.Tensor, params: torch.Tensor) -> torch.Tensor:
        rpm = state[:, 0]
        power_out = state[:, 1]
        bearing_temp = state[:, 2]
        vibration = state[:, 3]

        # Power must not exceed rated capacity × efficiency factor
        rated_power = params[:, 0]
        efficiency = params[:, 1]
        power_constraint = torch.relu(power_out - rated_power * efficiency)

        # Bearing temperature rises with RPM squared (simplified)
        ambient_temp = params[:, 2]
        expected_temp_rise = 0.0003 * (rpm ** 2)
        temp_constraint = torch.abs(bearing_temp - (ambient_temp + expected_temp_rise))

        # Vibration scales with RPM in normal operating range
        expected_vibration = 0.001 * rpm
        vibration_constraint = torch.relu(vibration - expected_vibration * 3)  # 3x threshold

        return power_constraint.mean() + temp_constraint.mean() + vibration_constraint.mean()


class ReducedOrderModel:
    """
    Lightweight surrogate model distilled from a trained PINN.

    Designed for real-time inference (<10ms). Retrained weekly from fresh PINN outputs.
    Falls back to conservative action if physics residual exceeds threshold.

    Usage:
        rom = ReducedOrderModel.load("models/turbine-042-rom-v3")
        result = rom.predict(current_state, horizon_seconds=300)
        if result.out_of_distribution:
            # Don't act on unreliable simulation
            use_conservative_fallback()
    """

    OOD_RESIDUAL_THRESHOLD = 0.15  # Physics residual above this = out of distribution

    def __init__(self, net: nn.Module, physics: PhysicsConstraints, state_schema: list[str]):
        self.net = net
        self.physics = physics
        self.state_schema = state_schema
        self.net.eval()

    @classmethod
    def load(cls, path: str) -> "ReducedOrderModel":
        checkpoint = torch.load(Path(path) / "checkpoint.pt", map_location="cpu")
        net = _build_rom_net(checkpoint["input_dim"], checkpoint["output_dim"])
        net.load_state_dict(checkpoint["model_state"])
        physics_cls = checkpoint["physics_class"]
        return cls(net=net, physics=physics_cls(), state_schema=checkpoint["state_schema"])

    def predict(
        self, current_state: dict, horizon_seconds: int = 300
    ) -> SimulationResult:
        """Predict asset state at t + horizon_seconds."""
        t0 = time.time()
        state_tensor = self._dict_to_tensor(current_state)
        horizon_tensor = torch.tensor([[horizon_seconds]], dtype=torch.float32)

        with torch.no_grad():
            input_tensor = torch.cat([state_tensor, horizon_tensor], dim=-1)
            predicted = self.net(input_tensor)

        residual = float(self.physics.residual(predicted, state_tensor))
        confidence = max(0.0, 1.0 - residual / self.OOD_RESIDUAL_THRESHOLD)

        return SimulationResult(
            predicted_state=self._tensor_to_dict(predicted),
            horizon_seconds=horizon_seconds,
            physics_residual=residual,
            confidence=min(1.0, confidence),
            inference_ms=(time.time() - t0) * 1000,
            out_of_distribution=residual > self.OOD_RESIDUAL_THRESHOLD,
        )

    def simulate_what_if(
        self, current_state: dict, param_change: dict, horizon_seconds: int = 300
    ) -> SimulationResult:
        """Predict state after applying a parameter change."""
        modified_state = {**current_state, **param_change}
        return self.predict(modified_state, horizon_seconds)

    def _dict_to_tensor(self, state: dict) -> torch.Tensor:
        values = [state.get(k, 0.0) for k in self.state_schema]
        return torch.tensor([values], dtype=torch.float32)

    def _tensor_to_dict(self, tensor: torch.Tensor) -> dict:
        return {k: float(v) for k, v in zip(self.state_schema, tensor[0])}


def _build_rom_net(input_dim: int, output_dim: int) -> nn.Module:
    return nn.Sequential(
        nn.Linear(input_dim, 128),
        nn.ReLU(),
        nn.Linear(128, 64),
        nn.ReLU(),
        nn.Linear(64, output_dim),
    )
