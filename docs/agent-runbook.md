# Agent Runbook: Agentic Digital Twin Platform

Operational guide for running and troubleshooting the Agentic Twin in production.

---

## Starting the Twin

```bash
# Production (Kubernetes)
kubectl apply -f infra/k8s/twin-agent.yaml
kubectl rollout status deployment/twin-agent -n digital-twin

# Local dev
docker compose up -d twin-agent
docker compose logs -f twin-agent
```

## Health Checks

| Check | Command | Healthy value |
|-------|---------|---------------|
| Kafka consumer lag | `kafka-consumer-groups --bootstrap-server kafka:9092 --describe --group twin-{asset_id}` | lag < 100 |
| Agent cycle rate | Grafana → "Twin Agent" dashboard → "Cycles/min" | ≥ 10/min |
| ROM inference latency | Grafana → p99 ROM latency | < 10ms |
| LLM call rate | Grafana → "LLM Calls/hr" | proportional to anomaly rate |
| Iceberg freshness | `SELECT max(snapshot_time) FROM features.sensor_aggregates` | < 1 min old |

## Alert Runbook

### ALERT: `twin_kafka_consumer_lag_high`

**Condition:** Consumer lag > 1000 for > 2 minutes.

**Cause:** Agent cycle is slower than sensor event rate, or Kafka partition rebalance.

**Actions:**
1. Check agent logs for slow LLM calls: `kubectl logs -n digital-twin deploy/twin-agent | grep "LLM call"`
2. If LLM latency > 3s consistently: rotate to a faster model (`ANTHROPIC_MODEL=claude-3-haiku-20240307`)
3. If agent crashed: `kubectl rollout restart deployment/twin-agent -n digital-twin`
4. If Kafka partition rebalance: wait 60s for rebalance to complete, lag should recover

### ALERT: `twin_rom_ood_rate_high`

**Condition:** ROM out-of-distribution rate > 10% over 5 minutes.

**Cause:** Asset operating outside the ROM's training distribution (new operating mode, post-maintenance state change, or ROM is stale).

**Actions:**
1. Check recent CMMS activity — was maintenance performed? New operating setpoints?
2. If ROM is stale: trigger manual Dagster materialization of `rom` asset
3. If asset operating in a genuinely new regime: pause auto-actions until new ROM is trained
4. Set `action_confidence` threshold to 0.90 temporarily to require human approval for all actions

### ALERT: `twin_heal_action_failed`

**Condition:** SelfHealAgent `execute()` returned `success=False`.

**Actions:**
1. Find `action_id` in audit log: `SELECT * FROM audit_log WHERE action_id = '{id}'`
2. Check SCADA connectivity: `ping scada.plant.internal`
3. Check CMMS API: `curl -s https://cmms.plant.internal/api/health`
4. If SCADA write failed: verify OPC-UA certificate is not expired
5. Escalate to ops team with audit log entry for manual execution of the action

### ALERT: `twin_llm_error_rate_high`

**Condition:** LLM API error rate > 5% over 10 minutes.

**Actions:**
1. Check Anthropic status: https://status.anthropic.com
2. If API outage: twin falls back to statistical pre-filter only (no LLM classification). Monitor continues to detect threshold breaches but won't recommend actions. Acceptable degraded mode for up to 30 minutes.
3. If not an outage: check `ANTHROPIC_API_KEY` environment variable is set correctly

## Manual Approval Flow

When a recommended action has confidence < 0.70, the LangGraph graph pauses at `interrupt_before=["heal"]` and sends an approval request to the ops dashboard.

To approve from the command line (bypassing ops dashboard):
```python
from src.agents.orchestrator import TwinOrchestrator
import asyncio

orchestrator = TwinOrchestrator(asset_id="turbine-042")
config = {"configurable": {"thread_id": "turbine-042"}}
state = orchestrator.graph.get_state(config).values
print(f"Action: {state['recommended_action']}, Confidence: {state['action_confidence']}")

# Approve
orchestrator.graph.update_state(config, {"action_approved": True})
asyncio.run(orchestrator.graph.arun(None, config))

# Reject (action is skipped, cycle continues)
orchestrator.graph.update_state(config, {"action_approved": False})
asyncio.run(orchestrator.graph.arun(None, config))
```

## ROM Retraining (Manual Trigger)

The weekly Dagster schedule (`0 2 * * 1`) retrains automatically. To trigger manually:
```bash
# Via Dagster CLI
dagster job execute -j weekly_model_refresh -m dagster_jobs.twin_pipeline

# Via Dagster UI
# Navigate to Jobs → weekly_model_refresh → Launchpad → Launch Run
```

After retraining, verify ROM accuracy:
```bash
dagster asset check --select rom
```
The check enforces R² > 0.97 vs the full PINN. If it fails, the old ROM stays active.

## Key Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `ASSET_ID` | — | Required. Asset identifier (e.g. `turbine-042`) |
| `ANTHROPIC_API_KEY` | — | Required. Anthropic API key |
| `ANTHROPIC_MODEL` | `claude-3-5-sonnet-20241022` | LLM model ID |
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:9092` | Kafka broker address |
| `SCHEMA_REGISTRY_URL` | `http://schema-registry:8081` | Confluent Schema Registry |
| `ICEBERG_REST_URL` | `http://iceberg-rest:8182` | Iceberg REST catalog |
| `LOG_LEVEL` | `INFO` | Python logging level |
