"""Failure alerts to Slack (FR-PF4, OBS-5, PRD 7.3).

    make alert-test                  # send a test message (needs SLACK_WEBHOOK_URL in .env)

Every flow has `on_failure=[flow_failed]` and `on_crashed=[flow_failed]`: when a flow run
ends failed (after its task retries) one message is posted to the Slack incoming webhook in
SLACK_WEBHOOK_URL, with the flow, the month, the reason and a link to the run in the Prefect
UI. A failure whose reason is a broken reconciliation (DQ-03, DQ-12, a stage or the month
not reconciling) is titled as such, so it stands out from an infrastructure failure.

Alerting never breaks the pipeline: with no webhook the alert is only logged, and an error
posting it is logged, not raised.
"""

import logging
import os
import re
from collections.abc import Callable, Mapping
from typing import Any, Protocol

import httpx

log = logging.getLogger(__name__)

MONTH_FAILED = "Month failed"
RECON_BROKEN = "Reconciliation broken"
FLOW_FAILED = "Flow failed"
RECON = re.compile(r"reconcil|DQ-03|DQ-12|dq03_|slices_cover_source", re.IGNORECASE)
MAX_REASON = 1200
DEFAULT_UI = "http://localhost:24200"

Post = Callable[..., Any]


class FlowRun(Protocol):
    id: Any
    name: str
    parameters: dict[str, Any]


class State(Protocol):
    message: str | None
    name: str


def title(flow_name: str, reason: str) -> str:
    if RECON.search(reason):
        return RECON_BROKEN
    return MONTH_FAILED if "month" in flow_name else FLOW_FAILED


def ui_url(env: Mapping[str, str] = os.environ) -> str:
    """The Prefect UI: PREFECT_UI_URL, else PREFECT_API_URL without /api."""
    if env.get("PREFECT_UI_URL"):
        return env["PREFECT_UI_URL"].rstrip("/")
    api = env.get("PREFECT_API_URL", "").rstrip("/")
    return api.removesuffix("/api") if api else DEFAULT_UI


def reason_lines(message: str | None) -> str:
    """The useful end of a failure message: SystemExit/Error lines first, then the rest."""
    text = (message or "no message").strip()
    key = [line for line in text.splitlines() if re.search(r"SystemExit|Error|failed", line)]
    out = "\n".join(dict.fromkeys(key[-5:])) or text
    return out if len(out) <= MAX_REASON else "…" + out[-MAX_REASON:]


def failure_message(flow_name: str, run: FlowRun, state: State, ui: str) -> dict[str, str]:
    params = run.parameters or {}
    scope = params.get("month") or "..".join(
        str(params[k]) for k in ("start", "end") if params.get(k)
    )
    reason = reason_lines(state.message)
    head = f"{title(flow_name, reason)}: {flow_name}" + (f" {scope}" if scope else "")
    link = f"{ui}/runs/flow-run/{run.id}"
    return {
        "text": f":rotating_light: *{head}* ({state.name})\n```{reason}```\n<{link}|{run.name}>"
    }


def notify(
    payload: Mapping[str, str],
    *,
    webhook: str | None = None,
    post: Post = httpx.post,
) -> bool:
    """Post to the Slack webhook; True if Slack accepted it. Never raises."""
    url = webhook if webhook is not None else os.environ.get("SLACK_WEBHOOK_URL", "")
    if not url:
        log.warning("ALERT (no SLACK_WEBHOOK_URL, logged only): %s", payload.get("text", ""))
        return False
    try:
        resp = post(url, json=dict(payload), timeout=10)
        resp.raise_for_status()
    except Exception as err:
        log.error("ALERT not sent (%s): %s", err, payload.get("text", ""))
        return False
    return True


def flow_failed(flow: Any, flow_run: FlowRun, state: State) -> None:
    """Prefect on_failure / on_crashed hook."""
    notify(failure_message(flow.name, flow_run, state, ui_url()))


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    ok = notify({"text": ":white_check_mark: lichess-analytics-platform: test alert"})
    print("ALERT sent" if ok else "ALERT not sent: set SLACK_WEBHOOK_URL in .env (see above)")
    if not ok:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
