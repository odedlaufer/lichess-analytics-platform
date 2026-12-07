from dataclasses import dataclass, field
from typing import Any

import httpx
import pytest

from flows.pipeline import ALERTS, NETWORK_STAGES, STAGES, retry_options
from ops import alerts
from ops.alerts import (
    FLOW_FAILED,
    MONTH_FAILED,
    RECON_BROKEN,
    failure_message,
    notify,
    reason_lines,
    title,
    ui_url,
)


@dataclass
class Run:
    parameters: dict[str, Any] = field(default_factory=dict)
    id: str = "abc-123"
    name: str = "happy-otter"


@dataclass
class St:
    message: str | None
    name: str = "Failed"


@dataclass
class Flow:
    name: str


TAIL = (
    "Flow run encountered an exception: RuntimeError: make silver M=2013-01 exited 2; "
    "last lines:\nSILVER 2013-01 rows 121332\n"
    "SystemExit: silver 2013-01: reconciliation failed\nmake: *** [silver] Error 1"
)


class Recorder:
    def __init__(self, status: int = 200, exc: Exception | None = None) -> None:
        self.calls: list[tuple[str, Any]] = []
        self.status, self.exc = status, exc

    def __call__(self, url: str, json: Any, timeout: float) -> httpx.Response:
        self.calls.append((url, json))
        if self.exc:
            raise self.exc
        return httpx.Response(self.status, request=httpx.Request("POST", url))


@pytest.mark.parametrize(
    ("flow", "reason", "expected"),
    [
        ("process-month", "make download exited 2", MONTH_FAILED),
        ("process-month-sliced", "slicer exited 1", MONTH_FAILED),
        ("backfill", "backfill failed for ['2013-02']", FLOW_FAILED),
        ("process-month", "SystemExit: silver 2013-01: reconciliation failed", RECON_BROKEN),
        ("load-warehouse", "ch-load 2013-01: DQ-12 failed for ['games']", RECON_BROKEN),
        ("process-month-sliced", "finalize 2026-10: failed ['dq03_reconciled']", RECON_BROKEN),
        ("process-month-sliced", "failed ['slices_cover_source']", RECON_BROKEN),
    ],
)
def test_title(flow: str, reason: str, expected: str) -> None:
    assert title(flow, reason) == expected


def test_ui_url() -> None:
    assert ui_url({"PREFECT_API_URL": "http://localhost:24200/api"}) == "http://localhost:24200"
    assert ui_url({"PREFECT_UI_URL": "http://x:1/", "PREFECT_API_URL": "y"}) == "http://x:1"
    assert ui_url({}) == "http://localhost:24200"


def test_reason_keeps_the_error_lines() -> None:
    out = reason_lines(TAIL)
    assert "SystemExit: silver 2013-01: reconciliation failed" in out
    assert "SILVER 2013-01 rows" not in out
    assert reason_lines(None) == "no message"
    assert reason_lines("plain text") == "plain text"


def test_reason_is_bounded() -> None:
    out = reason_lines("Error " + "x" * 5000)
    assert len(out) == alerts.MAX_REASON + 1
    assert out.startswith("…")


def test_failure_message_month() -> None:
    msg = failure_message("process-month", Run({"month": "2013-01"}), St(TAIL), "http://ui")
    text = msg["text"]
    assert text.startswith(":rotating_light: *Reconciliation broken: process-month 2013-01*")
    assert "(Failed)" in text
    assert "<http://ui/runs/flow-run/abc-123|happy-otter>" in text


def test_failure_message_range() -> None:
    run = Run({"start": "2013-01", "end": "2016-12"})
    text = failure_message("backfill", run, St("boom", "Crashed"), "u")["text"]
    assert "*Flow failed: backfill 2013-01..2016-12* (Crashed)" in text


def test_notify_posts_to_webhook() -> None:
    post = Recorder()
    assert notify({"text": "hi"}, webhook="https://hooks.example/x", post=post)
    assert post.calls == [("https://hooks.example/x", {"text": "hi"})]


def test_notify_without_webhook_only_logs(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.delenv("SLACK_WEBHOOK_URL", raising=False)
    post = Recorder()
    assert not notify({"text": "hi"}, post=post)
    assert post.calls == []
    assert "logged only" in caplog.text


@pytest.mark.parametrize(
    "post", [Recorder(status=500), Recorder(exc=httpx.ConnectError("down"))]
)  # fmt: skip
def test_notify_never_raises(post: Recorder, caplog: pytest.LogCaptureFixture) -> None:
    assert not notify({"text": "hi"}, webhook="https://hooks.example/x", post=post)
    assert "ALERT not sent" in caplog.text


def test_hook_sends_one_alert(monkeypatch: pytest.MonkeyPatch) -> None:
    sent: list[dict[str, str]] = []
    monkeypatch.setattr(alerts, "notify", sent.append)
    monkeypatch.setenv("PREFECT_API_URL", "http://localhost:24200/api")
    alerts.flow_failed(Flow("process-month"), Run({"month": "2016-01"}), St("make exited 2"))
    assert len(sent) == 1
    assert "Month failed: process-month 2016-01" in sent[0]["text"]


def test_main_exits_nonzero_without_webhook(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("SLACK_WEBHOOK_URL", raising=False)
    with pytest.raises(SystemExit):
        alerts.main()


def test_every_flow_alerts_on_failure_and_crash() -> None:
    from flows.pipeline import backfill, process_month
    from flows.sliced import process_month_sliced
    from flows.warehouse import load_warehouse

    for f in (process_month, backfill, process_month_sliced, load_warehouse):
        assert f.on_failure_hooks == ALERTS["on_failure"], f.name
        assert f.on_crashed_hooks == ALERTS["on_crashed"], f.name


def test_network_stages_retry_with_backoff() -> None:
    assert retry_options("download") == {
        "retries": 3,
        "retry_delay_seconds": [30, 60, 120],
        "retry_jitter_factor": 0.5,
    }
    for target in set(STAGES) - NETWORK_STAGES:
        assert retry_options(target) == {"retries": 0}
