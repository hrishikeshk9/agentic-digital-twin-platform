"""
Asset state synchronization: merges live Kafka stream with Iceberg cold storage.

The state window used by MonitorAgent contains:
  - Live readings: last N events from Kafka consumer (in-memory ring buffer)
  - Historical context: 15-minute rolling aggregates from Iceberg

This two-layer design keeps latency <100ms for the live path while giving
the LLM enough historical context to distinguish a transient spike from a
degradation trend.
"""
from __future__ import annotations

import asyncio
import logging
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Any

logger = logging.getLogger(__name__)

LIVE_WINDOW_SIZE = 50       # Keep last 50 readings per sensor in memory
COLD_WINDOW_MINUTES = 15    # Historical aggregate covers this window


@dataclass
class AssetState:
    """Snapshot of an asset's sensor state at a point in time."""
    asset_id: str
    snapshot_ms: int
    live_readings: dict[str, Any]          # Latest value per sensor
    historical_agg: dict[str, Any]         # 15-min rolling stats per sensor
    sensor_count: int = 0
    freshness_ok: bool = True              # False if newest reading > 5s old


class AssetStateSync:
    """
    Merges live Kafka readings (ring buffer) with Iceberg historical aggregates.

    Usage:
        sync = AssetStateSync(asset_id="turbine-042")
        await sync.start()              # starts background Kafka consumer

        state = await sync.get_latest() # returns merged dict for MonitorAgent
        await sync.stop()
    """

    STALE_THRESHOLD_S = 5.0  # Flag state as stale if newest reading older than this

    def __init__(
        self,
        asset_id: str,
        kafka_topic: str | None = None,
        iceberg_table: str = "features.sensor_aggregates",
        bootstrap_servers: str = "kafka:9092",
        schema_registry_url: str = "http://schema-registry:8081",
    ):
        self.asset_id = asset_id
        self.kafka_topic = kafka_topic or f"sensor.{asset_id}"
        self.iceberg_table = iceberg_table
        self.bootstrap_servers = bootstrap_servers
        self.schema_registry_url = schema_registry_url

        self._live_buffers: dict[str, deque] = {}  # sensor_id → ring buffer
        self._consumer_task: asyncio.Task | None = None
        self._running = False

    async def start(self):
        """Start background Kafka consumer to populate live buffers."""
        self._running = True
        self._consumer_task = asyncio.create_task(self._consume_loop())
        logger.info(f"[{self.asset_id}] State sync started on {self.kafka_topic}")

    async def stop(self):
        self._running = False
        if self._consumer_task:
            self._consumer_task.cancel()
            try:
                await self._consumer_task
            except asyncio.CancelledError:
                pass

    async def get_latest(self) -> dict:
        """
        Return merged asset state dict for MonitorAgent.

        Merges live ring buffer (latest values) with Iceberg 15-min aggregates.
        Always returns a dict even if Kafka consumer has no data yet — historical
        aggregates from Iceberg serve as a cold-start fallback.
        """
        live = self._extract_live_snapshot()
        historical = await self._fetch_historical_aggregates()

        now_ms = int(time.time() * 1000)
        newest_ts = max((r["timestamp_ms"] for r in live.values()), default=0)
        freshness_ok = (now_ms - newest_ts) / 1000 < self.STALE_THRESHOLD_S if newest_ts else False

        return {
            "asset_id": self.asset_id,
            "snapshot_ms": now_ms,
            "freshness_ok": freshness_ok,
            **{k: v["value"] for k, v in live.items()},
            **{f"{k}_15m_mean": v.get("mean") for k, v in historical.items()},
            **{f"{k}_15m_std": v.get("std") for k, v in historical.items()},
            **{f"{k}_15m_max": v.get("max") for k, v in historical.items()},
        }

    def _extract_live_snapshot(self) -> dict[str, dict]:
        """Return the latest reading per sensor from ring buffers."""
        snapshot = {}
        for sensor_id, buf in self._live_buffers.items():
            if buf:
                snapshot[sensor_id] = buf[-1]  # Most recent reading
        return snapshot

    async def _fetch_historical_aggregates(self) -> dict[str, dict]:
        """
        Query Iceberg for 15-minute rolling stats per sensor.

        In production this calls an Iceberg REST catalog via PyIceberg.
        Returns an empty dict on error so the live path is never blocked.
        """
        try:
            from src.sync.iceberg_reader import IcebergAggregateReader
            reader = IcebergAggregateReader(table=self.iceberg_table)
            return await reader.fetch_rolling_stats(
                asset_id=self.asset_id,
                window_minutes=COLD_WINDOW_MINUTES,
            )
        except Exception as e:
            logger.warning(f"[{self.asset_id}] Iceberg aggregate fetch failed: {e} — using live only")
            return {}

    async def _consume_loop(self):
        """Background task: stream Kafka events into live ring buffers."""
        from src.ingestion.kafka_consumer import TwinStateConsumer

        consumer = TwinStateConsumer(
            topic=self.kafka_topic,
            asset_id=self.asset_id,
            bootstrap_servers=self.bootstrap_servers,
            schema_registry_url=self.schema_registry_url,
        )

        try:
            async for event in consumer.stream():
                if not self._running:
                    break

                sensor_id = event.sensor_id
                if sensor_id not in self._live_buffers:
                    self._live_buffers[sensor_id] = deque(maxlen=LIVE_WINDOW_SIZE)

                self._live_buffers[sensor_id].append({
                    "value": event.value,
                    "unit": event.unit,
                    "timestamp_ms": event.timestamp_ms,
                    "quality": event.quality,
                })

        except asyncio.CancelledError:
            consumer.stop()
        except Exception as e:
            logger.error(f"[{self.asset_id}] Kafka consume loop error: {e}")
            consumer.stop()
