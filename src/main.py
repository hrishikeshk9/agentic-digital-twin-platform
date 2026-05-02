"""
Entry point for the Agentic Digital Twin agent.

Reads ASSET_ID from environment, starts AssetStateSync (Kafka consumer),
then runs the TwinOrchestrator LangGraph loop.
"""
from __future__ import annotations

import asyncio
import logging
import os
import signal

import structlog

log = structlog.get_logger()


def _configure_logging():
    level = os.getenv("LOG_LEVEL", "INFO").upper()
    logging.basicConfig(
        level=getattr(logging, level, logging.INFO),
        format="%(asctime)s %(name)s %(levelname)s %(message)s",
    )
    structlog.configure(
        wrapper_class=structlog.make_filtering_bound_logger(
            getattr(logging, level, logging.INFO)
        ),
    )


async def run(asset_id: str):
    from src.agents.orchestrator import TwinOrchestrator
    from src.sync.state_sync import AssetStateSync

    sync = AssetStateSync(asset_id=asset_id)
    await sync.start()

    orchestrator = TwinOrchestrator(
        asset_id=asset_id,
        model=os.getenv("ANTHROPIC_MODEL", "claude-3-5-sonnet-20241022"),
    )

    loop = asyncio.get_running_loop()
    stop_event = asyncio.Event()

    def _handle_signal():
        log.info("shutdown_signal_received", asset_id=asset_id)
        stop_event.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, _handle_signal)

    log.info("twin_starting", asset_id=asset_id)
    try:
        agent_task = asyncio.create_task(orchestrator.run())
        stop_task = asyncio.create_task(stop_event.wait())
        done, pending = await asyncio.wait(
            {agent_task, stop_task}, return_when=asyncio.FIRST_COMPLETED
        )
        for task in pending:
            task.cancel()
    finally:
        await sync.stop()
        log.info("twin_stopped", asset_id=asset_id)


def main():
    _configure_logging()
    asset_id = os.environ.get("ASSET_ID")
    if not asset_id:
        raise SystemExit("ASSET_ID environment variable is required")
    asyncio.run(run(asset_id))


if __name__ == "__main__":
    main()
