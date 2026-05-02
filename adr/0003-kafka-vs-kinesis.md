# ADR 0003 — Kafka vs Kinesis for the Real-Time Data Fabric

**Status:** Accepted  
**Date:** 2025-01

---

## Context

Sub-second synchronization between physical sensors and the digital twin requires a high-throughput, low-latency event streaming backbone. We evaluated the two dominant options: Apache Kafka (self-hosted or Confluent managed) and AWS Kinesis (managed).

Requirements:
- End-to-end latency < 200ms from sensor → twin state update
- Throughput: 50,000 sensor readings/second at peak (100 assets × 500 sensors × 1 Hz)
- Replay: ability to replay up to 7 days of sensor history for model retraining
- Schema evolution: sensor payload schemas change as firmware is updated; consumers must handle gracefully
- Multi-consumer: 4+ consumers per topic (state sync, Flink processing, archival, agent context)

---

## Options Considered

**Option 1: AWS Kinesis Data Streams**

*Strengths:* Zero infrastructure. Deep AWS integration (Lambda triggers, Firehose to S3, native IAM). Auto-scaling shards. No Zookeeper/KRaft management.

*Weaknesses:* Maximum retention is 7 days (extended retention costs extra). Consumer model (shard iterator, checkpointing) is more limited than Kafka's consumer groups. Fan-out to 4+ consumers per shard requires Kinesis Enhanced Fan-Out, which adds cost and complexity. Latency is typically 70-200ms — acceptable but not optimal. Flink's Kinesis connector is less mature than its Kafka connector. Vendor lock-in: all consumers must use AWS SDK; migrating to multi-cloud requires rewriting consumer code.

**Option 2: Apache Kafka (self-hosted on Kubernetes)**

*Strengths:* Best-in-class Flink integration (Kafka is Flink's native source). Consumer groups with independent offsets — 4 consumers on the same topic incur no additional per-consumer cost. Schema Registry (Confluent or AWS Glue Schema Registry) handles payload evolution. Retention configurable up to unlimited (storage-bounded). Sub-50ms end-to-end latency on properly tuned clusters. Open standard: not vendor-locked.

*Weaknesses:* Operational overhead: Kafka cluster management (broker scaling, partition rebalancing, Zookeeper/KRaft, monitoring). Requires expertise to tune for throughput at scale.

**Option 3: Confluent Cloud (managed Kafka)**

*Strengths:* Kafka API compatibility (no code changes vs self-hosted). Zero operational overhead — Confluent manages brokers, replication, and scaling. Schema Registry included. Strong SLA (99.99% uptime). Multi-cloud capable.

*Weaknesses:* Cost at our throughput: 50,000 events/second × 500 bytes avg = ~25 MB/s. Confluent Cloud pricing at this throughput is ~$3,000-5,000/month. At current scale, self-hosted Kafka on Kubernetes costs ~$600/month (2x 4-broker clusters, r5.2xlarge). 5-8x cost difference.

---

## Decision

Use self-hosted Kafka on Kubernetes (Option 2) initially, with Confluent Cloud as a migration path if operational overhead becomes unsustainable.

Key factors:
1. **Flink integration.** Flink's Kafka connector is the most mature in the ecosystem. Our Flink processing jobs (windowed aggregations, anomaly signals) depend on Kafka's offset model for exactly-once processing guarantees.
2. **Cost.** At our throughput (50k events/sec), self-hosted is 5-8x cheaper than Confluent Cloud. The $2-4k/month difference funds 1 additional engineer day per week.
3. **Schema Registry.** Confluent Schema Registry (OSS version) deployed alongside Kafka enforces Avro/Protobuf schema compatibility. Sensor firmware updates that change payload schema are caught at ingest, not at the agent.
4. **Retention.** 7-day replay window for PINN retraining is not a Kinesis limitation (it supports 7 days), but Kafka's configurable retention avoids the constraint entirely.

**Deployment:** Strimzi Kafka Operator on EKS. Kafka cluster: 6 brokers (2 per AZ), replication factor 3. KRaft mode (no Zookeeper). Schema Registry on separate deployment.

**Migration path:** If the team shrinks below 3 infrastructure engineers, migrate to Confluent Cloud. The Kafka API compatibility means zero application code changes.

---

## Consequences

**Positive:**
- Sub-50ms sensor → Kafka latency on properly tuned cluster
- Flink jobs use Kafka's native checkpoint/offset model for exactly-once processing
- Schema Registry prevents breaking schema changes from reaching consumers silently

**Negative:**
- Kafka cluster operations (rebalancing, broker replacement, version upgrades) require infrastructure expertise
- Strimzi operator upgrades occasionally require manual intervention; added to quarterly ops calendar
- Total Kafka infrastructure cost (~$600/month) must be actively monitored as throughput scales

**Mitigations:**
- Strimzi operator manages broker lifecycle; common operations (scaling, rolling upgrades) are automated
- Kafka operational runbook covers the top-5 failure modes
- Confluent Cloud account pre-configured for fast migration if needed

---

## Revisit Triggers

- If team infrastructure capacity drops below 3 engineers, migrate to Confluent Cloud
- If throughput grows 10x (to 500k events/sec), re-evaluate self-hosted cluster cost vs Confluent enterprise pricing
- If Kinesis significantly improves its Flink connector and fan-out model, re-evaluate for AWS-native deployments
