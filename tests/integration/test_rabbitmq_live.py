"""Opt-in checks against a real RabbitMQ virtual host."""

from __future__ import annotations

import os
from uuid import uuid4

import aio_pika
import pytest
from orbit_workers import WorkMessage

from orbit_workers_rabbitmq import RabbitMQWorkQueue, RabbitMQWorkQueueConfig

pytestmark = [
    pytest.mark.live,
    pytest.mark.skipif(
        not os.environ.get("ORBIT_RABBITMQ_URL"),
        reason="set ORBIT_RABBITMQ_URL to an isolated disposable RabbitMQ virtual host",
    ),
]


async def test_real_queue_publishes_receives_retries_and_acknowledges() -> None:
    """Exercise confirmed publication, broker delivery, retry, and manual ack end to end."""
    broker_url = os.environ["ORBIT_RABBITMQ_URL"]
    suffix = uuid4().hex
    queue_name = f"orbit.integration.{suffix}"
    dead_exchange = f"orbit.integration.dead.{suffix}"
    config = RabbitMQWorkQueueConfig(
        url=broker_url,
        queue=queue_name,
        dead_letter_exchange=dead_exchange,
        quorum_initial_group_size=1,
        prefetch_count=2,
    )
    adapter = RabbitMQWorkQueue(config)
    observer: aio_pika.RobustConnection | None = None

    try:
        await adapter.startup()
        observer = await aio_pika.connect_robust(broker_url, timeout=10)
        observer_channel = await observer.channel()
        dead_queue = await observer_channel.get_queue(f"{queue_name}.dead", ensure=True)
        await adapter.publish(
            WorkMessage(
                queue=queue_name,
                message_id=f"message-{suffix}",
                payload=b"first delivery",
                headers={"source": "live-integration"},
            )
        )
        first = await adapter.receive(timeout=10)
        assert first is not None
        assert first.message.payload == b"first delivery"
        assert first.message.headers["source"] == "live-integration"
        assert first.attempt == 1

        await first.retry(0)
        retried = await adapter.receive(timeout=10)
        assert retried is not None
        assert retried.message.message_id == f"message-{suffix}"
        assert retried.message.payload == b"first delivery"
        assert retried.attempt == 2
        await retried.ack()

        terminal_id = f"terminal-{suffix}"
        await adapter.publish(
            WorkMessage(queue=queue_name, message_id=terminal_id, payload=b"terminal delivery")
        )
        terminal = await adapter.receive(timeout=10)
        assert terminal is not None
        assert terminal.message.message_id == terminal_id
        await terminal.reject()

        dead_letter = await dead_queue.get(timeout=10, fail=False)
        assert dead_letter is not None
        assert dead_letter.message_id == terminal_id
        assert dead_letter.body == b"terminal delivery"
        await dead_letter.ack()
    finally:
        try:
            if observer is not None:
                await observer.close()
        finally:
            try:
                await adapter.aclose()
            finally:
                cleanup_connection = await aio_pika.connect_robust(broker_url, timeout=10)
                try:
                    channel = await cleanup_connection.channel()
                    await channel.queue_delete(queue_name)
                    await channel.queue_delete(f"{queue_name}.dead")
                    await channel.exchange_delete(dead_exchange)
                finally:
                    await cleanup_connection.close()
