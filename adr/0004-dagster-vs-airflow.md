# ADR 0004 — Dagster vs Airflow for Pipeline Orchestration

**Status:** Accepted  
**Date:** 2025-01

---

## Context

The digital twin platform has complex data pipelines: raw sensor streams → cleaned feature tables → PINN training data → model training → ROM distillation → agent context. Each step must be traceable — when an agent makes a wrong prediction, we need to know exactly which sensor readings, which model version, and which feature computation produced the agent's context.

This is a lineage requirement, not just an orchestration requirement. "What data produced this prediction?" must be answerable in <5 seconds during an incident.

---

## Options Considered

**Option 1: Apache Airflow**

De facto standard for workflow orchestration. Task-based DAGs. Managed via Astronomer or self-hosted.

*Strengths:* Largest ecosystem. Most ML teams have Airflow experience. Rich operator library. Strong community support.

*Weaknesses:* Airflow's model is task-centric, not data-centric. It tracks whether a task ran successfully, not what data it produced or consumed. Lineage requires a separate tool (OpenLineage, Marquez) or significant custom instrumentation. Re-running a failed pipeline from the middle requires careful thought about idempotency — Airflow tasks don't natively know if their output already exists. For our use case, knowing "model v3.2 was trained on sensor data snapshot X" requires Airflow + a separate metadata store + custom logging.

**Option 2: Dagster**

Asset-based orchestration. Pipelines are defined as software-defined assets — each asset (table, model, feature set) declares what it depends on and how to produce it. Dagster tracks asset materialization history, upstream/downstream dependencies, and freshness automatically.

*Strengths:* Asset graph is the lineage model — you get lineage for free as a consequence of defining your pipeline correctly. "What data produced model v3.2?" is a Dagster UI query, not a custom investigation. Re-running from the middle is safe: Dagster knows which assets are stale and which are current. Data quality checks (Dagster's `@asset_check`) are first-class. Tight integration with dbt, Spark, and Pandas. The asset graph visualized in Dagster's UI is exactly the architecture diagram you'd draw by hand.

*Weaknesses:* Dagster is a larger conceptual shift than Airflow for teams used to task-based thinking. Smaller ecosystem than Airflow. Some enterprise integrations (specific cloud services, legacy systems) have thinner Dagster operator support.

**Option 3: Prefect**

Modern Python-native orchestration. Flow-based, not asset-based.

*Strengths:* Excellent developer experience. Python-native (flows are just Python functions). Managed cloud option (Prefect Cloud). Good UI.

*Weaknesses:* Like Airflow, flow-based rather than asset-based. Lineage requires additional instrumentation. Less aligned with our primary requirement (data lineage for model predictions).

---

## Decision

Use Dagster (Option 2).

The lineage requirement is the deciding factor. In an industrial platform where an agent's action (triggering maintenance, adjusting SCADA parameters) must be auditable, "what data produced this decision?" is not optional. Dagster's asset model makes this answerable without additional infrastructure.

**Asset graph for the twin pipeline:**

```
raw_sensor_readings          (source: Kafka → Iceberg)
    ↓
cleaned_sensor_stream        (cleaned: outliers removed, schema validated)
    ↓
feature_table_vibration      feature_table_temperature   feature_table_power
    ↓                              ↓                             ↓
                    pinn_training_dataset
                              ↓
                    pinn_model_v{n}          (trained PINN)
                              ↓
                    rom_v{n}                 (distilled ROM)
                              ↓
                    agent_context            (monitor + simulation context)
```

Every materialization is recorded with timestamp, run ID, and asset version. When an incident occurs: look up the agent action in the audit log → find the agent context asset version → find the ROM and PINN versions → find the training data snapshot. Full lineage in 3 clicks.

---

## Consequences

**Positive:**
- Lineage from sensor reading to agent action is automatic, not instrumented
- Stale asset detection: Dagster knows when `pinn_model_v4` is stale because its upstream `pinn_training_dataset` was re-materialized
- Asset checks enforce data quality at each pipeline stage; a failed check blocks downstream materializations

**Negative:**
- Airflow-experienced engineers need 1-2 weeks to reframe thinking from tasks to assets
- Some external integrations (specific SCADA systems, legacy historian databases) require custom Dagster IO managers
- Dagster Cloud (managed) is more expensive than Astronomer (managed Airflow) at equivalent usage

**Mitigations:**
- Internal Dagster onboarding guide covers the task-to-asset mental model shift
- Custom IO managers for SCADA historian access are shared in `src/dagster_io/`

---

## Revisit Triggers

- If Airflow introduces first-class asset lineage (OpenLineage integration has improved; track progress)
- If the team grows primarily from Airflow-experienced engineers and the learning curve cost becomes significant
- If Prefect adds asset-based lineage as a core feature (announced on roadmap as of 2025)
