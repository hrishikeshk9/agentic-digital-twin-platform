# Architecture: Agentic Digital Twin Platform

## Overview

The platform transforms passive digital twins (read-only simulation dashboards) into
Autonomous Agentic Twins that detect anomalies, simulate interventions, and execute
remediation actions — with human-in-the-loop approval for high-stakes changes.

## System Layers

```
┌─────────────────────────────────────────────────────────────────┐
│  Physical Layer                                                  │
│  Turbines · Compressors · Heat Exchangers · Pumps               │
│  → Edge PLCs → OPC-UA → Kafka Connect                           │
└───────────────────────┬─────────────────────────────────────────┘
                        │ Avro / Schema Registry
┌───────────────────────▼─────────────────────────────────────────┐
│  Data Fabric                                                     │
│  Kafka (sensor.{asset_id}) → Flink (windowed aggregates)        │
│  → Iceberg (raw.sensor_readings, features.sensor_aggregates)    │
└───────────────────────┬─────────────────────────────────────────┘
                        │
┌───────────────────────▼─────────────────────────────────────────┐
│  Twin Core (per asset)                                           │
│  ┌──────────┐    ┌──────────────────────┐    ┌───────────────┐ │
│  │  PINN    │───▶│  ROM (distilled)     │───▶│  State Sync  │ │
│  │ (weekly) │    │  <10ms inference     │    │  (live+cold)  │ │
│  └──────────┘    └──────────────────────┘    └───────────────┘ │
└───────────────────────┬─────────────────────────────────────────┘
                        │
┌───────────────────────▼─────────────────────────────────────────┐
│  Agent Layer (LangGraph StateGraph)                             │
│                                                                  │
│  ┌─────────┐  anomaly   ┌──────────┐  action    ┌───────────┐  │
│  │ Monitor │──────────▶│ Simulate │──────────▶│ Self-Heal │  │
│  │  Agent  │           │  Agent   │           │   Agent   │  │
│  └────▲────┘           └──────────┘           └─────┬─────┘  │
│       │                                         INTERRUPT     │
│       │◀──────────────────────────────────────── (approval)  │
└───────┼─────────────────────────────────────────────┬─────────┘
        │ loop                                        │
┌───────┼─────────────────────────────────────────────▼─────────┐
│  Action Layer                                                    │
│  SCADA (OPC-UA setpoint writes) · CMMS (Maximo work orders)    │
│  Grafana alerts · Audit log (immutable)                         │
└─────────────────────────────────────────────────────────────────┘
```

## Data Flow: Anomaly → Action

1. **Sensor event** arrives on `sensor.{asset_id}` Kafka topic (Avro-encoded)
2. **TwinStateConsumer** deserializes and pushes to in-memory ring buffer (50 readings/sensor)
3. **AssetStateSync** merges live buffer with Iceberg 15-min rolling aggregates
4. **MonitorAgent** runs statistical pre-filter (ISO 10816-3 thresholds). If all normal → log and loop. If threshold exceeded → LLM classifies anomaly type and severity.
5. **SimulationAgent** generates candidate actions for the anomaly type, runs ROM `simulate_what_if()` for each (t+5min, t+60min), sends all simulation results to LLM for ranked recommendation.
6. **LangGraph** pauses at `interrupt_before=["heal"]`. If confidence ≥ 0.70 → auto-approve. If < 0.70 → push to ops dashboard and wait for human approval event.
7. **SelfHealAgent** writes audit log entry, routes to SCADA writer (parameter change) or CMMS client (work order), logs result.

## Key Design Decisions

| Decision | Choice | Rationale |
|----------|--------|-----------|
| Agent framework | LangGraph | Continuous loops, explicit state machine, interrupt support (→ ADR 0001) |
| Simulation | PINN + ROM | Physics constraints prevent impossible predictions (→ ADR 0002) |
| Message bus | Kafka self-hosted | 5-8x cheaper than Confluent Cloud at 50k events/s, Flink integration (→ ADR 0003) |
| Pipeline | Dagster | Asset-based lineage: "what data produced this decision?" in 3 clicks (→ ADR 0004) |

## Latency Budget

| Stage | Latency | Notes |
|-------|---------|-------|
| Kafka → consumer | <50ms | poll interval = 50ms |
| State sync (live) | <5ms | in-memory ring buffer |
| State sync (Iceberg) | 50-200ms | async, doesn't block live path |
| Statistical pre-filter | <1ms | no I/O |
| ROM inference | <10ms | 3-layer net, CPU inference |
| LLM call (monitor) | 300-800ms | only on threshold breach |
| LLM call (simulation) | 600-1500ms | larger context (all ROM results) |
| SCADA write | 10-50ms | OPC-UA direct write |
| **End-to-end (normal)** | **<100ms** | no LLM call |
| **End-to-end (anomaly)** | **1-3s** | LLM calls dominate |

## Data Lineage

Dagster tracks every asset materialization. When an incident occurs:
1. Find the agent action in the audit log → get `action_id`
2. In Dagster UI, look up `agent_context` asset version for that timestamp
3. Follow upstream: `rom_v{n}` ← `pinn_model_v{n}` ← `pinn_training_dataset` ← feature tables ← `cleaned_sensor_stream` ← `raw_sensor_readings`
4. Each hop shows: run ID, timestamp, which sensor partition, which model version

"What sensor data caused this action?" is a 3-click Dagster UI query.
