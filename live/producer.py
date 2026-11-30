"""Kafka publishing for the collectors (FR-LV8): idempotent producer, acks=all, keyed messages.

Keys: game_id for game topics, user_id for status, so a game's or player's events stay ordered
in one partition. Anything invalid goes to dlq.lichess with the reason.
"""

import os
from datetime import UTC, datetime
from typing import Any

from confluent_kafka import Producer
from pydantic import BaseModel

from live.models import DeadLetter

DLQ_TOPIC = "dlq.lichess"


def producer_config(bootstrap: str) -> dict[str, Any]:
    return {
        "bootstrap.servers": bootstrap,
        "enable.idempotence": True,  # no duplicates on retry; implies acks=all, in-order
        "acks": "all",
        "linger.ms": 20,
        "compression.type": "zstd",
        "client.id": "lichess-live-collectors",
        # localhost resolves to ::1 first, but Kafka is published on 127.0.0.1 only
        "broker.address.family": "v4",
    }


class Publisher:
    def __init__(self, producer: Any) -> None:
        self.producer = producer
        self.sent = 0
        self.dead = 0

    @classmethod
    def from_env(cls) -> "Publisher":
        bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "localhost:29092")
        return cls(Producer(producer_config(bootstrap)))

    def publish(self, topic: str, key: str, message: BaseModel) -> None:
        self.producer.produce(topic, key=key.encode(), value=message.model_dump_json().encode())
        self.producer.poll(0)  # serve delivery callbacks without blocking
        self.sent += 1

    def dead_letter(self, source: str, key: str | None, payload: str, error: str) -> None:
        letter = DeadLetter(
            source=source,
            key=key,
            payload=payload[:10_000],
            error=error[:2_000],
            at=datetime.now(UTC),
        )
        self.publish(DLQ_TOPIC, key or source, letter)
        self.dead += 1

    def flush(self, timeout_s: float = 10.0) -> int:
        """Wait for outstanding messages; returns how many are still undelivered."""
        return int(self.producer.flush(timeout_s))
