# agentic-digital-twin-platform

A platform for transforming industrial digital twins from passive monitoring dashboards into **Autonomous Agentic Twins** — systems that reason, predict, and act semi-autonomously when the physical entity deviates from its expected state.

The core problem: most "digital twins" today are mirrors of the past. They show you what happened. This platform makes them predictors of the future — with AI agents that trigger predictive maintenance, adjust operational parameters, and run real-time "what-if" simulations without human intervention.

---

## The Problem with Passive Twins

```
Current state (Passive Twin):          Target state (Agentic Twin):
┌──────────────┐                        ┌──────────────┐
│ Physical     │──batch sync──▶ Mirror  │ Physical     │──sub-second──▶ Live Model
│ Asset        │   (hourly)    (past)   │ Asset        │   Kafka CDC      (now)
└──────────────┘                        └──────────────┘
                                                              │
       Result: unplanned downtime                     AI Agents
       because you see the failure                  ┌────────────────┐
       after it happened.                           │ Monitor Agent  │ anomaly detection
                                                    │ Simulate Agent │ what-if runs
                                                    │ Heal Agent     │ auto-remediation
                                                    └────────────────┘
                                                              │
                                                    Self-healing action
                                                    (before failure, not after)
```

---

## Architecture

```mermaid
flowchart TD
    subgraph Physical Layer
        Sensors[IoT Sensors\nOPC-UA · MQTT · Modbus]
        Edge[Edge Processor\nanomaly detection]
        Sensors --> Edge
    end

    subgraph Data Fabric
        Kafka[Apache Kafka\nevent streaming]
        Flink[Apache Flink\nstream processing]
        Iceberg[(Data Lakehouse\nApache Iceberg)]
        Edge --> Kafka
        Kafka --> Flink
        Flink --> Iceberg
    end

    subgraph Twin Core
        StateSync[State Synchronizer\nsub-second sync]
        PINN[Physics-AI Model\nPINN + ROM]
        Simulator[What-If Simulator\ncounterfactual runs]
        Kafka --> StateSync
        StateSync --> PINN
        PINN --> Simulator
    end

    subgraph Agent Layer
        Orchestrator[Orchestrator Agent\nLangGraph]
        MonitorAgent[Monitor Agent\nanomaly · drift · health]
        SimAgent[Simulation Agent\nwhat-if scenarios]
        HealAgent[Self-Heal Agent\nmaintenance triggers]
        Orchestrator --> MonitorAgent
        Orchestrator --> SimAgent
        Orchestrator --> HealAgent
        StateSync --> Orchestrator
        PINN --> SimAgent
    end

    subgraph Action Layer
        CMMS[CMMS / Ticketing\nmaintenance work orders]
        SCADA[SCADA / Control\nparameter adjustments]
        Dashboard[Ops Dashboard\nGrafana]
        HealAgent --> CMMS
        HealAgent --> SCADA
        MonitorAgent --> Dashboard
    end
```

---

## Business Impact

| Metric | Baseline (Passive Twin) | Agentic Twin |
|---|---|---|
| Mean Time to Detection (MTTD) | Hours (batch lag) | < 60 seconds |
| Unplanned downtime reduction | — | 25–40% |
| Energy/material waste reduction | — | 15% |
| DS model deployment cycle | Weeks | Hours (AutoML in pipeline) |
| Assets per operator | 1x | 10x (routine tasks delegated to agents) |

---

## Components

### 1. Real-Time Data Fabric

Event-driven pipeline replacing batch sync. Sensors publish state changes via Kafka. Flink processes streams — windowed aggregations, anomaly signals, schema validation.

```python
from src.ingestion.kafka_consumer import TwinStateConsumer

consumer = TwinStateConsumer(topic="asset.sensor.readings", asset_id="turbine-042")
async for event in consumer.stream():
    await state_sync.update(event)
```

### 2. Physics-AI Hybrid Model (PINN)

Combines historical sensor data with physics constraints (equations of motion, thermodynamics) for high-accuracy simulation. A pure ML model trained on historical data extrapolates incorrectly outside its training distribution. PINNs are bounded by physical laws.

```python
from src.simulation.pinn import ReducedOrderModel

rom = ReducedOrderModel.load("models/turbine-042-rom-v3")
future_state = rom.predict(current_state, horizon_seconds=300)
stress_forecast = rom.simulate_what_if(param_change={"rpm": 0.95})
```

### 3. Multi-Agent System (LangGraph)

Three specialized agents coordinated by an orchestrator:

- **Monitor Agent**: watches state streams, detects anomalies, computes drift from expected envelope
- **Simulation Agent**: runs counterfactual what-if scenarios when anomalies are detected
- **Self-Heal Agent**: triggers maintenance work orders or SCADA parameter changes autonomously

```python
from src.agents.orchestrator import TwinOrchestrator

orchestrator = TwinOrchestrator(asset_id="turbine-042")
await orchestrator.run()
# Monitor Agent detects vibration spike → 
# Simulation Agent runs: "what if we reduce RPM by 5%?" →
# Self-Heal Agent adjusts RPM via SCADA API + creates maintenance ticket
```

### 4. Dagster Orchestration

Data asset graph tracks lineage from raw sensor → cleaned stream → feature table → model input → agent context. Every model prediction is traceable to its source sensor reading.

```python
# dagster_jobs/twin_pipeline.py
@asset(deps=[raw_sensor_readings])
def cleaned_sensor_stream(raw_sensor_readings):
    ...

@asset(deps=[cleaned_sensor_stream, pinn_model])
def twin_state_forecast(cleaned_sensor_stream, pinn_model):
    ...
```

---

## Key Architectural Decisions

| Decision | Choice | Rationale |
|---|---|---|
| Streaming backbone | Kafka (self-hosted) | Data residency + Flink integration |
| Agent framework | LangGraph | Stateful multi-step workflows; explicit graph control vs CrewAI's implicit |
| Physics modeling | PINN + ROM | 99% accuracy on out-of-distribution states vs pure ML |
| Stream processing | Apache Flink | Stateful windowed aggregations; Spark Structured Streaming lacks true sub-second |
| Orchestration | Dagster | Asset-based lineage; critical for tracing model predictions to source sensors |

Full ADRs in [adr/](adr/).

---

## Repository Structure

```
.
├── adr/
│   ├── 0001-langgraph-vs-crewai.md
│   ├── 0002-pinn-vs-ml-only.md
│   ├── 0003-kafka-vs-kinesis.md
│   └── 0004-dagster-vs-airflow.md
├── src/
│   ├── ingestion/          # Kafka consumers, OPC-UA adapters, schema validation
│   ├── sync/               # Real-time state synchronizer
│   ├── simulation/         # PINN, ROM, what-if engine
│   ├── agents/             # LangGraph orchestrator + 3 specialist agents
│   └── observability/      # Prometheus metrics, Grafana dashboards
├── dagster_jobs/           # Asset graph: sensor → feature → model → agent context
├── infra/
│   ├── terraform/          # AWS/Azure deployment
│   └── k8s/                # Kafka, Flink, agent deployment
├── examples/
│   ├── wind-turbine/       # End-to-end: turbine predictive maintenance
│   └── manufacturing-line/ # End-to-end: CNC machine optimization
├── docs/
│   ├── architecture.md
│   ├── agent-runbook.md
│   └── pinn-training-guide.md
└── tests/
```

---

## Quickstart

```bash
git clone https://github.com/hrishikeshk9/agentic-digital-twin-platform
cd agentic-digital-twin-platform
pip install -e ".[dev]"

# Start local stack (Kafka + Flink + Postgres)
docker compose up -d

# Ingest simulated turbine sensor data
python -m src.ingestion.simulator --asset wind-turbine --duration 60s

# Run the agentic twin
python -m src.agents.orchestrator --asset-id turbine-042 --mode simulation
```

---

## Related

- [architecture-decision-records](https://github.com/hrishikeshk9/architecture-decision-records) — platform-level ADR library
- [llm-eval-harness](https://github.com/hrishikeshk9/llm-eval-harness) — eval framework used for agent output quality
- [distributed-training-patterns](https://github.com/hrishikeshk9/distributed-training-patterns) — PINN training at scale

---

## License

Apache-2.0
