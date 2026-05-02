# ADR 0002 — Physics-Informed Neural Networks vs Pure ML for Twin Simulation

**Status:** Accepted  
**Date:** 2025-01

---

## Context

The digital twin's Simulation Agent needs a model that can predict future asset states and run "what-if" scenarios. For example: "If we reduce turbine RPM by 5%, what happens to bearing temperature over the next 10 minutes?"

This is not a standard ML prediction task. The model must:
1. Generalize to operating conditions outside the training data (the "what-if" scenarios are by definition unusual)
2. Respect physical constraints (a temperature prediction that violates thermodynamics is worse than no prediction)
3. Run in real-time alongside the live data stream (<100ms for a simulation horizon of 5 minutes)
4. Produce interpretable outputs that maintenance engineers can reason about

---

## Options Considered

**Option 1: Pure data-driven ML (LSTM / Transformer on sensor time series)**

Train a sequence model on historical sensor data. Predict future states from recent history.

*Strengths:* Well-understood. Easy to train with standard frameworks. Good interpolation accuracy within the training distribution. Fast inference.

*Weaknesses:* Catastrophic extrapolation failure. A turbine operating at 110% rated load for the first time — exactly the scenario the simulation agent needs to handle — is outside the training distribution. The model will produce physically impossible predictions (e.g., negative temperatures, power outputs exceeding rated capacity) with no way to detect that the prediction is unreliable. An agent acting on an unphysical prediction causes the failure it was supposed to prevent.

Empirical evidence from our own testing: an LSTM trained on 2 years of normal turbine operation predicted a bearing temperature of -12°C when simulating a scenario 15% outside its training envelope. A maintenance engineer would catch this; an autonomous agent would not.

**Option 2: Physics-Informed Neural Networks (PINNs)**

Neural network with physics equations (PDEs, conservation laws) embedded in the loss function. The network learns to fit observed data while satisfying physical constraints.

*Strengths:* Bounded by physics — cannot produce thermodynamically impossible predictions. Extrapolates meaningfully outside the training distribution because physics constraints hold regardless of whether that operating point was in the training set. Smaller training data requirement (physics provides the inductive bias). Interpretable: the residual of the physics equation at any point tells you how much the model is "violating" physics — a natural uncertainty signal.

*Weaknesses:* Requires formulating the relevant physics equations for each asset type. A turbine requires different equations than a compressor or a heat exchanger. Domain expertise to formulate PDE constraints correctly. Training is slower and more complex than pure ML. Full PINNs are too slow for real-time simulation; Reduced-Order Models (ROMs) are needed for runtime performance.

**Option 3: Physics simulation (Ansys / FEA) with ML surrogate**

High-fidelity physics simulation (finite element analysis) as ground truth. Train an ML surrogate model to approximate the simulation output at interactive speed.

*Strengths:* Highest accuracy for known physical regimes. The ML surrogate is fast (<10ms) while the FEA provides the training signal.

*Weaknesses:* FEA models require specialized domain expertise and significant setup time per asset type. FEA simulation of a complex industrial asset for a 5-minute horizon takes minutes to hours — too slow for training data generation at scale. Licensing costs for FEA tools (Ansys, COMSOL) are significant. The surrogate inherits the FEA's limitations: it only generalizes to scenarios the FEA was trained to cover.

---

## Decision

Use PINN with Reduced-Order Model (ROM) distillation (Option 2).

Full PINNs train with physics-constrained loss and achieve physically bounded predictions. For runtime, a ROM is distilled from the PINN: a lightweight model (typically a small feedforward network or Gaussian process) trained on PINN outputs across the expected operating envelope. The ROM runs in <10ms; the full PINN is used for offline training and periodic ROM refresh.

**PINN training:**
- Physics equations embedded as additional loss terms: energy conservation, thermal dynamics, mechanical stress constraints specific to the asset type
- Training data: 2 years of sensor history + synthetic data from operating envelope boundaries
- Uncertainty quantification: ensemble of 5 PINNs; disagreement between ensemble members signals out-of-distribution inputs

**ROM distillation:**
- ROM trained on PINN predictions across a grid of operating points
- Retrained weekly or when the PINN ensemble detects significant data drift
- ROM accuracy gate: must achieve R²>0.97 vs full PINN on a held-out simulation set before deployment

**Fallback:**
If the ROM's physics residual exceeds threshold (indicating it is operating in a regime it was not trained on), the agent falls back to a conservative "degrade gracefully" action rather than relying on an unreliable simulation.

---

## Consequences

**Positive:**
- Physically bounded predictions: the Simulation Agent cannot recommend an action based on a thermodynamically impossible forecast
- Meaningful extrapolation: "what-if" scenarios for unusual operating conditions produce useful results
- ROM runs in <10ms, meeting real-time requirements
- Physics residual provides a natural, interpretable uncertainty signal

**Negative:**
- PINN formulation requires domain expertise per asset class (turbine, compressor, heat exchanger are all different)
- ROM retraining is a recurring pipeline cost (~4 hours of GPU compute per asset type, weekly)
- Physics equation errors in the PINN produce systematic biases that are harder to detect than random ML errors

**Mitigations:**
- Physics equations are version-controlled and reviewed by domain engineers before PINN training
- ROM vs PINN agreement is monitored continuously; significant divergence triggers automatic ROM refresh
- Asset-type abstraction layer allows new asset types to be onboarded by implementing a `PhysicsConstraints` interface

---

## Revisit Triggers

- If a foundation model for industrial time series (e.g., a pre-trained model on large asset corpora) achieves robust out-of-distribution generalization, re-evaluate pure ML
- If Ansys ROM toolkit or NVIDIA Omniverse provides pre-built ROM generation for standard asset types, evaluate replacing custom PINN with vendor-provided simulation
- If PINN formulation effort per asset type exceeds 2 engineer-weeks, evaluate whether the quality improvement justifies the cost vs. Option 3 for that asset type
