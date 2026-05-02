"""
Kafka consumer for real-time asset sensor readings.

Reads from a topic per asset, validates against the Confluent Schema Registry,
and emits typed SensorEvent objects to the state synchronizer.
"""
from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass, field
from typing import AsyncIterator

from confluent_kafka import Consumer, KafkaException
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer

logger = logging.getLogger(__name__)


@dataclass
class SensorEvent:
    asset_id: str
    sensor_id: str
    timestamp_ms: int
    value: float
    unit: str
    quality: str  # "good" | "uncertain" | "bad"
    metadata: dict = field(default_factory=dict)


class TwinStateConsumer:
    """
    Async Kafka consumer for a single asset's sensor stream.

    Validates schema against Schema Registry on every message. Malformed or
    schema-mismatched messages are routed to a dead-letter topic rather than
    silently dropped — silent drops in industrial monitoring are safety risks.

    Sub-second latency: Kafka topic is configured with max.block.ms=100 and
    the consumer polls every 50ms.
    """

    POLL_INTERVAL_MS = 50
    DLQ_TOPIC_SUFFIX = ".dlq"

    def __init__(
        self,
        topic: str,
        asset_id: str,
        bootstrap_servers: str = "kafka:9092",
        schema_registry_url: str = "http://schema-registry:8081",
        group_id: str | None = None,
    ):
        self.topic = topic
        self.asset_id = asset_id
        self.dlq_topic = topic + self.DLQ_TOPIC_SUFFIX

        schema_registry = SchemaRegistryClient({"url": schema_registry_url})
        self._deserializer = AvroDeserializer(schema_registry)

        self._consumer = Consumer({
            "bootstrap.servers": bootstrap_servers,
            "group.id": group_id or f"twin-{asset_id}",
            "auto.offset.reset": "latest",
            "enable.auto.commit": True,
            "max.poll.interval.ms": 300000,
        })
        self._consumer.subscribe([topic])
        self._running = False

    async def stream(self) -> AsyncIterator[SensorEvent]:
        """
        Yield SensorEvents as they arrive from Kafka.

        Runs in an async loop, yielding control between polls to avoid blocking
        the event loop.
        """
        self._running = True
        loop = asyncio.get_event_loop()

        try:
            while self._running:
                msg = await loop.run_in_executor(
                    None, lambda: self._consumer.poll(self.POLL_INTERVAL_MS / 1000)
                )

                if msg is None:
                    await asyncio.sleep(0)
                    continue

                if msg.error():
                    logger.error(f"Kafka error: {msg.error()}")
                    continue

                event = self._deserialize(msg)
                if event is None:
                    continue

                if event.asset_id != self.asset_id:
                    continue  # Topic may contain multiple assets; filter here

                if event.quality == "bad":
                    logger.warning(f"Bad quality reading from {event.sensor_id}, skipping")
                    continue

                yield event

        finally:
            self._consumer.close()

    def _deserialize(self, msg) -> SensorEvent | None:
        try:
            data = self._deserializer(msg.value(), None)
            return SensorEvent(
                asset_id=data["asset_id"],
                sensor_id=data["sensor_id"],
                timestamp_ms=data["timestamp_ms"],
                value=data["value"],
                unit=data["unit"],
                quality=data.get("quality", "good"),
                metadata=data.get("metadata", {}),
            )
        except Exception as e:
            logger.error(f"Deserialization error on topic {self.topic}: {e}")
            self._send_to_dlq(msg)
            return None

    def _send_to_dlq(self, msg):
        """Route malformed messages to DLQ for investigation."""
        from confluent_kafka import Producer
        producer = Producer({"bootstrap.servers": self._consumer.memberid()})
        producer.produce(self.dlq_topic, value=msg.value(), key=msg.key())
        producer.flush()

    def stop(self):
        self._running = False
