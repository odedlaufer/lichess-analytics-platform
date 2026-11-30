import json
from typing import Any

from live.models import UserStatus
from live.producer import DLQ_TOPIC, Publisher, producer_config


class FakeProducer:
    def __init__(self) -> None:
        self.messages: list[tuple[str, bytes, bytes]] = []

    def produce(self, topic: str, key: bytes, value: bytes) -> None:
        self.messages.append((topic, key, value))

    def poll(self, timeout: float) -> int:
        return 0

    def flush(self, timeout: float) -> int:
        return 0


def test_producer_is_idempotent_with_acks_all() -> None:
    cfg: dict[str, Any] = producer_config("localhost:29092")
    assert cfg["enable.idempotence"] is True
    assert cfg["acks"] == "all"
    assert cfg["broker.address.family"] == "v4"


def test_publish_keys_and_serialises() -> None:
    fake = FakeProducer()
    pub = Publisher(fake)
    status = UserStatus.model_validate({"id": "kenkons", "polled_at": "2026-11-30T12:00:00Z"})
    pub.publish("lichess.user.status", "kenkons", status)
    topic, key, value = fake.messages[0]
    assert (topic, key) == ("lichess.user.status", b"kenkons")
    assert json.loads(value)["user_id"] == "kenkons"


def test_dead_letter_goes_to_dlq_with_reason() -> None:
    fake = FakeProducer()
    pub = Publisher(fake)
    pub.dead_letter("status_poller", "batch-1", '{"bad": 1}', "100 ids sent, 99 rows back")
    topic, key, value = fake.messages[0]
    assert (topic, key) == (DLQ_TOPIC, b"batch-1")
    assert json.loads(value)["error"] == "100 ids sent, 99 rows back"
    assert pub.dead == 1
