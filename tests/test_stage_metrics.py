import io
import json
import urllib.request
from types import SimpleNamespace
from typing import Any

import pytest

from spark.jobs import lake


def fake_spark(app: str) -> Any:
    return SimpleNamespace(
        sparkContext=SimpleNamespace(uiWebUrl="http://driver:4040", applicationId=app)
    )


def serve(monkeypatch: pytest.MonkeyPatch, stages: list[dict[str, int]]) -> None:
    body = json.dumps(stages).encode()
    monkeypatch.setattr(urllib.request, "urlopen", lambda url, timeout: io.BytesIO(body))


def test_each_job_in_one_app_gets_only_its_own_stages(monkeypatch: pytest.MonkeyPatch) -> None:
    spark = fake_spark("app-slice")
    bronze = {
        "shuffleReadBytes": 5,
        "shuffleWriteBytes": 4,
        "memoryBytesSpilled": 100,
        "diskBytesSpilled": 10,
    }
    serve(monkeypatch, [bronze])
    assert lake.stage_metrics(spark) == {
        "shuffle_read_bytes": 5,
        "shuffle_write_bytes": 4,
        "spill_bytes": 110,
    }
    silver = {
        "shuffleReadBytes": 1,
        "shuffleWriteBytes": 1,
        "memoryBytesSpilled": 0,
        "diskBytesSpilled": 0,
    }
    serve(monkeypatch, [bronze, silver])
    assert lake.stage_metrics(spark) == {
        "shuffle_read_bytes": 1,
        "shuffle_write_bytes": 1,
        "spill_bytes": 0,
    }


def test_another_app_starts_from_zero(monkeypatch: pytest.MonkeyPatch) -> None:
    serve(monkeypatch, [{"shuffleReadBytes": 7, "memoryBytesSpilled": 3}])
    assert (
        lake.stage_metrics(fake_spark("app-a"))
        == lake.stage_metrics(fake_spark("app-b"))
        == {
            "shuffle_read_bytes": 7,
            "shuffle_write_bytes": 0,
            "spill_bytes": 3,
        }
    )
