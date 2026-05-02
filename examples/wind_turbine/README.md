# Example: Wind Turbine Agentic Twin

Demonstrates the platform end-to-end against a simulated 2.5 MW onshore wind turbine.

## Scenario

A progressive bearing wear fault is injected into the simulated sensor stream.
The twin detects the anomaly (vibration + temperature deviation), runs ROM simulations
of three candidate interventions, recommends `reduce_rpm_10pct` with 0.83 confidence,
and auto-approves the SCADA parameter change (above 0.70 threshold).

Timeline:
- t=0:    Readings normal, monitor cycles pass without LLM call
- t=120s: Vibration exceeds 7.1 mm/s threshold → LLM classifies `bearing_wear`, severity=0.62
- t=121s: ROM simulates reduce_rpm_10pct | increase_lubrication | schedule_inspection
- t=122s: LLM recommends reduce_rpm_10pct (confidence=0.83)
- t=122s: Graph pauses at interrupt_before=["heal"] → auto-approved (0.83 > 0.70 threshold)
- t=123s: SelfHealAgent writes RPM_SETPOINT -10% to SCADA, creates CMMS inspection ticket

## Running

```bash
# Start the full local stack
docker compose up -d

# Tail twin-agent logs to watch the detection→action cycle
docker compose logs -f twin-agent

# View the Dagster asset graph
open http://localhost:3000

# View Grafana dashboards
open http://localhost:3001  # admin/admin
```

## Key files

| File | Purpose |
|------|---------|
| `config.yaml` | Turbine-specific sensor schema and thresholds |
| `simulate_fault.py` | Injects progressive bearing wear into Kafka |
| `verify_outcome.py` | Checks SCADA register was written correctly |

## Expected output

```
INFO  [turbine-042] Cycle 1: anomaly=False severity=0.00
INFO  [turbine-042] Cycle 2: anomaly=False severity=0.00
...
INFO  [turbine-042] Cycle 8: anomaly=True severity=0.62 type=bearing_wear
INFO  [turbine-042] ROM simulation: reduce_rpm_10pct → bearing_temp_c 92.1→87.3 (5min)
INFO  [turbine-042] Recommended: reduce_rpm_10pct confidence=0.83
INFO  [APPROVAL] Action: reduce_rpm_10pct Confidence: 0.83 → auto-approved
INFO  [STUB SCADA] turbine-042: RPM_SETPOINT delta=-10%
INFO  [turbine-042] Cycle 9: anomaly=False severity=0.12
```
