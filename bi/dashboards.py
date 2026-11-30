"""Build the Superset dashboards from code (FR-BI1 to FR-BI3).

Idempotent: datasets, charts and dashboards are matched by name and updated, never duplicated.
Chart parameters follow the shapes of Superset 6.1's own example dashboards; charts are stored
without a query_context, as those examples are, and render from their parameters.

    make dashboards
"""

import json
import os
import re
from dataclasses import dataclass, field
from typing import Any

import httpx

BASE = f"http://localhost:{os.environ.get('SUPERSET_PORT', '28088')}"
DATABASE = "lichess_clickhouse"
# Time series cover the continuous backfill. 2017-04 (the first clock month, loaded for the
# benchmark) is in the warehouse, but 2017-01..03 are not, so lines would cross a gap.
CONTINUOUS_UNTIL = "2017-01-01"
LIVE_WINDOW = "6 HOUR"
# Charts this script owns carry this description; pruning never touches other charts.
MANAGED = "Managed by bi/dashboards.py"
# Titles used before the MANAGED tag existed (removed once if still present).
FORMER_NAMES = (
    "Average daily active players by speed (per month)",
    "Games per month by speed",
    "Games per session",
    "Retention by first-game month (share active N months later)",
    "Most played opening families in blitz (share of the top 8)",
    "Time-forfeit rate by speed",
)


def metric(label: str, sql: str) -> dict[str, Any]:
    """An ad-hoc SQL metric."""
    return {
        "expressionType": "SQL",
        "sqlExpression": sql,
        "label": label,
        "hasCustomLabel": True,
        "optionName": "metric_" + re.sub(r"\W+", "_", label.lower()),
    }


def where(sql: str) -> dict[str, Any]:
    """An ad-hoc SQL filter."""
    return {"expressionType": "SQL", "clause": "WHERE", "sqlExpression": sql}


def timeseries(
    x: str, metrics: list[dict[str, Any]], groupby: list[str], **extra: Any
) -> dict[str, Any]:
    """Monthly time series, limited to the continuous range (see CONTINUOUS_UNTIL)."""
    filters = [where(f"{x} < '{CONTINUOUS_UNTIL}'"), *extra.pop("adhoc_filters", [])]
    params: dict[str, Any] = {
        "x_axis": x,
        "time_grain_sqla": "P1M",
        "metrics": metrics,
        "groupby": groupby,
        "adhoc_filters": filters,
        "row_limit": 10000,
        "show_legend": True,
        "legendOrientation": "top",
        "legendType": "scroll",
        "rich_tooltip": True,
        "x_axis_time_format": "smart_date",
        "y_axis_format": "SMART_NUMBER",
        "truncateXAxis": True,
        "color_scheme": "supersetColors",
    }
    params.update(extra)
    return params


def live_timeseries(
    x: str, metrics: list[dict[str, Any]], groupby: list[str], **extra: Any
) -> dict[str, Any]:
    """Per-minute series over the last LIVE_WINDOW of the live tables (no continuity filter)."""
    params = timeseries(x, metrics, groupby, **extra)
    params["adhoc_filters"] = [
        where(f"{x} > now() - INTERVAL {LIVE_WINDOW}"),
        *params["adhoc_filters"][1:],  # drop the history-only continuity filter
    ]
    params["time_grain_sqla"] = "PT1M"
    return params


def categorical(
    x: str, metrics: list[dict[str, Any]], groupby: list[str], **extra: Any
) -> dict[str, Any]:
    """Bars over a non-time column, over all loaded data."""
    params = timeseries(x, metrics, groupby, **extra)
    params.pop("time_grain_sqla")
    params["adhoc_filters"] = params["adhoc_filters"][1:]  # no time filter on a non-time axis
    params.update({"x_axis_sort_asc": True, "x_axis_sort_series": "name"})
    return params


@dataclass(frozen=True)
class Chart:
    name: str
    table: str  # schema.table
    viz: str
    params: dict[str, Any]
    width: int = 6
    height: int = 50


@dataclass
class Dashboard:
    title: str
    slug: str
    rows: list[list[Chart]] = field(default_factory=list)


WEIGHTED_WHITE = "SUM(white_rate * games) / SUM(games)"
WHITE_SCORE = (
    "(SUM(white_wins) + 0.5 * SUM(draws)) / (SUM(white_wins) + SUM(draws) + SUM(black_wins))"
)

ENGAGEMENT = Dashboard(
    "Lichess: engagement",
    "lichess-engagement",
    [
        [
            Chart(
                "Games analysed",
                "marts.player_daily_activity",
                "big_number_total",
                {"metric": metric("Games", "SUM(games)"), "y_axis_format": "SMART_NUMBER"},
                4,
                25,
            ),
            Chart(
                "Players",
                "core.dim_players",
                "big_number_total",
                {"metric": metric("Players", "COUNT(*)"), "y_axis_format": "SMART_NUMBER"},
                4,
                25,
            ),
            Chart(
                "Sessions",
                "marts.session_stats_monthly",
                "big_number_total",
                {"metric": metric("Sessions", "SUM(sessions)"), "y_axis_format": "SMART_NUMBER"},
                4,
                25,
            ),
        ],
        [
            Chart(
                "Average daily active players by speed, 2013–2016 (monthly average)",
                "marts.player_daily_activity",
                "echarts_timeseries_line",
                timeseries(
                    "day", [metric("Daily active players", "AVG(active_players)")], ["speed"]
                ),
                12,
            ),
        ],
        [
            Chart(
                "Games per month by speed, 2013–2016",
                "marts.player_daily_activity",
                "echarts_timeseries_line",
                timeseries("day", [metric("Games", "SUM(games)")], ["speed"]),
            ),
            Chart(
                "Games per session, 2013–2016",
                "marts.session_stats_monthly",
                "echarts_timeseries_line",
                timeseries(
                    "month", [metric("Games per session", "SUM(session_games) / SUM(sessions)")], []
                ),
            ),
        ],
        [
            Chart(
                "Retention: share of each 2013–2016 cohort active 1–12 months later",
                "marts.retention_cohorts",
                "heatmap_v2",
                {
                    "x_axis": "months_since",
                    "groupby": {
                        "expressionType": "SQL",
                        "sqlExpression": "formatDateTime(cohort_month, '%Y-%m')",
                        "label": "cohort",
                    },
                    "metric": metric("Retention", "MAX(retention)"),
                    "adhoc_filters": [
                        where("months_since BETWEEN 1 AND 12"),
                        where(f"cohort_month < '{CONTINUOUS_UNTIL}'"),
                    ],
                    "linear_color_scheme": "schemePuBuGn",
                    "normalize_across": "heatmap",
                    "show_legend": True,
                    "show_values": False,
                    "row_limit": 10000,
                    "sort_x_axis": "value_asc",
                    "sort_y_axis": "alpha_asc",
                    "y_axis_format": ".0%",
                    "value_bounds": [None, None],
                },
                12,
                80,
            ),
        ],
    ],
)

OPENINGS = Dashboard(
    "Lichess: openings",
    "lichess-openings",
    [
        [
            Chart(
                "Most played opening families in blitz, 2013–2016 (share of the top 8)",
                "marts.opening_trends_monthly",
                "echarts_timeseries_line",
                timeseries(
                    "month",
                    [metric("Games", "SUM(games)")],
                    ["opening_family"],
                    adhoc_filters=[where("speed = 'blitz'")],
                    series_limit=8,
                    series_limit_metric=metric("Games", "SUM(games)"),
                    contributionMode="row",
                    y_axis_format=".0%",
                ),
                12,
            ),
        ],
        [
            Chart(
                "Opening families: games and White score",
                "marts.opening_trends_monthly",
                "table",
                {
                    "query_mode": "aggregate",
                    "groupby": ["opening_family"],
                    "metrics": [metric("Games", "SUM(games)"), metric("White score", WHITE_SCORE)],
                    "timeseries_limit_metric": metric("Games", "SUM(games)"),
                    "order_desc": True,
                    "row_limit": 25,
                    "adhoc_filters": [],
                },
            ),
            Chart(
                "White score by rating band",
                "marts.opening_trends_monthly",
                "echarts_timeseries_line",
                categorical(
                    "rating_band",
                    [metric("White score", WHITE_SCORE)],
                    [],
                    adhoc_filters=[where("rating_band != 'unknown'")],
                    y_axis_format=".1%",
                    y_axis_bounds=[0.45, 0.56],
                    markerEnabled=True,
                ),
            ),
        ],
    ],
)

OUTCOMES = Dashboard(
    "Lichess: ratings and outcomes",
    "lichess-outcomes",
    [
        [
            Chart(
                "Result rates by rating band",
                "marts.rating_band_outcomes",
                "echarts_timeseries_bar",
                categorical(
                    "rating_band",
                    [
                        metric("White wins", WEIGHTED_WHITE),
                        metric("Draws", "SUM(draw_rate * games) / SUM(games)"),
                        metric("Black wins", "SUM(black_rate * games) / SUM(games)"),
                    ],
                    [],
                    stack="Stack",
                    y_axis_format=".0%",
                    y_axis_bounds=[0, 1],
                ),
            ),
            Chart(
                "Upset rate by rating gap (White minus Black)",
                "marts.rating_band_outcomes",
                "echarts_timeseries_bar",
                categorical(
                    "gap_bucket",
                    [metric("Upset rate", "SUM(upset_rate * games) / SUM(games)")],
                    [],
                    adhoc_filters=[where("upset_rate IS NOT NULL")],
                    y_axis_format=".0%",
                ),
            ),
        ],
        [
            Chart(
                "Time-forfeit rate by speed, 2013–2016",
                "marts.time_trouble",
                "echarts_timeseries_line",
                timeseries(
                    "month",
                    [metric("Time-forfeit rate", "SUM(time_forfeit_rate * games) / SUM(games)")],
                    ["speed"],
                    y_axis_format=".0%",
                ),
            ),
            Chart(
                "How games end, by speed",
                "marts.termination_mix",
                "echarts_timeseries_bar",
                categorical(
                    "speed",
                    [metric("Games", "SUM(games)")],
                    ["termination"],
                    stack="Stack",
                    contributionMode="row",
                    y_axis_format=".0%",
                ),
            ),
        ],
    ],
)

P95_SECONDS = "quantile(0.95)(dateDiff('millisecond', {t}, ingested_at)) / 1000"

LIVE = Dashboard(
    "Lichess: live",
    "lichess-live",
    [
        [
            Chart(
                "Tracked players playing (last 10 s)",
                "live.user_status",
                "big_number_total",
                {
                    # Superset forbids sub-queries in metrics: the last two polls (every 5 s),
                    # each player counted once
                    "metric": metric("Playing", "uniqExactIf(user_id, playing)"),
                    "adhoc_filters": [where("polled_at > now() - INTERVAL 10 SECOND")],
                    "y_axis_format": "SMART_NUMBER",
                },
                4,
                25,
            ),
            Chart(
                "Games enriched (last 24 h)",
                "live.game_details",
                "big_number_total",
                {
                    "metric": metric("Games", "COUNT(*)"),
                    "adhoc_filters": [where("last_move_at > now() - INTERVAL 24 HOUR")],
                    "y_axis_format": "SMART_NUMBER",
                },
                4,
                25,
            ),
            Chart(
                "Dead letters (last 24 h)",
                "live.dlq",
                "big_number_total",
                {
                    "metric": metric("Dead letters", "COUNT(*)"),
                    "adhoc_filters": [where("at > now() - INTERVAL 24 HOUR")],
                    "y_axis_format": "SMART_NUMBER",
                },
                4,
                25,
            ),
        ],
        [
            Chart(
                "Games started per minute by tracked players (last 6 h)",
                "live.game_events",
                "echarts_timeseries_line",
                live_timeseries(
                    "observed_at",
                    [metric("Games started", "uniqExact(game_id)")],
                    [],
                    adhoc_filters=[where("event = 'started'")],
                ),
                12,
            ),
        ],
        [
            Chart(
                "Pipeline latency p95 per minute, seconds (collector -> ClickHouse)",
                "live.user_status",
                "echarts_timeseries_line",
                live_timeseries(
                    "polled_at", [metric("p95 latency (s)", P95_SECONDS.format(t="polled_at"))], []
                ),
            ),
            Chart(
                "TV feed latency p95 per minute, seconds",
                "live.tv_moves",
                "echarts_timeseries_line",
                live_timeseries(
                    "observed_at",
                    [metric("p95 latency (s)", P95_SECONDS.format(t="observed_at"))],
                    [],
                ),
            ),
        ],
    ],
)

DASHBOARDS = (ENGAGEMENT, OPENINGS, OUTCOMES, LIVE)


def position(dashboard: Dashboard, chart_ids: dict[str, int]) -> dict[str, Any]:
    """Dashboard layout: one ROW per list of charts (widths add up to 12)."""
    pos: dict[str, Any] = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
        "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
        "HEADER_ID": {"type": "HEADER", "id": "HEADER_ID", "meta": {"text": dashboard.title}},
    }
    for r, row in enumerate(dashboard.rows, start=1):
        row_id = f"ROW-{r}"
        pos["GRID_ID"]["children"].append(row_id)
        pos[row_id] = {
            "type": "ROW",
            "id": row_id,
            "children": [],
            "parents": ["ROOT_ID", "GRID_ID"],
            "meta": {"background": "BACKGROUND_TRANSPARENT"},
        }
        for c, chart in enumerate(row, start=1):
            chart_id = f"CHART-{r}-{c}"
            pos[row_id]["children"].append(chart_id)
            pos[chart_id] = {
                "type": "CHART",
                "id": chart_id,
                "children": [],
                "parents": ["ROOT_ID", "GRID_ID", row_id],
                "meta": {
                    "chartId": chart_ids[chart.name],
                    "width": chart.width,
                    "height": chart.height,
                    "sliceName": chart.name,
                },
            }
    return pos


class Superset:
    def __init__(self) -> None:
        self.http = httpx.Client(base_url=BASE, timeout=60)
        login = self.http.post(
            "/api/v1/security/login",
            json={
                "username": os.environ["SUPERSET_ADMIN_USER"],
                "password": os.environ["SUPERSET_ADMIN_PASSWORD"],
                "provider": "db",
                "refresh": False,
            },
        )
        login.raise_for_status()
        self.http.headers["Authorization"] = f"Bearer {login.json()['access_token']}"
        csrf = self.http.get("/api/v1/security/csrf_token/")
        csrf.raise_for_status()
        self.http.headers["X-CSRFToken"] = csrf.json()["result"]
        self.http.headers["Referer"] = BASE

    def call(self, method: str, path: str, **kwargs: Any) -> dict[str, Any]:
        resp = self.http.request(method, path, **kwargs)
        if resp.status_code >= 400:
            raise RuntimeError(f"{method} {path} -> {resp.status_code}: {resp.text[:500]}")
        return dict(resp.json())

    def items(self, resource: str, columns: tuple[str, ...] = ()) -> list[dict[str, Any]]:
        cols = f"columns:!({','.join(columns)})," if columns else ""
        out = self.call("GET", f"/api/v1/{resource}/", params={"q": f"({cols}page_size:100)"})
        return list(out["result"])

    def prune_charts(self, keep: set[str]) -> list[str]:
        """Delete charts this script made that are no longer defined."""
        removed = []
        for chart in self.items("chart", ("id", "slice_name", "description")):
            name = chart["slice_name"]
            ours = chart.get("description") == MANAGED or name in FORMER_NAMES
            if ours and name not in keep:
                self.call("DELETE", f"/api/v1/chart/{chart['id']}")
                removed.append(name)
        return removed

    def database_id(self, name: str) -> int:
        for db in self.items("database"):
            if db["database_name"] == name:
                return int(db["id"])
        raise RuntimeError(f"database {name!r} not found in Superset")

    def dataset_id(self, db_id: int, table: str) -> int:
        schema, name = table.split(".")
        for ds in self.items("dataset"):
            if (
                ds["table_name"] == name
                and ds["schema"] == schema
                and ds["database"]["id"] == db_id
            ):
                return int(ds["id"])
        created = self.call(
            "POST",
            "/api/v1/dataset/",
            json={"database": db_id, "schema": schema, "table_name": name},
        )
        print(f"DASHBOARDS dataset created: {table}")
        return int(created["id"])

    def upsert(self, resource: str, key: str, value: str, payload: dict[str, Any]) -> int:
        for item in self.items(resource):
            if item.get(key) == value:
                self.call("PUT", f"/api/v1/{resource}/{item['id']}", json=payload)
                return int(item["id"])
        return int(self.call("POST", f"/api/v1/{resource}/", json=payload)["id"])


def main() -> None:
    ss = Superset()
    db_id = ss.database_id(DATABASE)
    for dash in DASHBOARDS:
        dash_id = ss.upsert(
            "dashboard",
            "dashboard_title",
            dash.title,
            {"dashboard_title": dash.title, "slug": dash.slug, "published": True},
        )
        chart_ids: dict[str, int] = {}
        for row in dash.rows:
            for chart in row:
                ds_id = ss.dataset_id(db_id, chart.table)
                params = {**chart.params, "viz_type": chart.viz, "datasource": f"{ds_id}__table"}
                chart_ids[chart.name] = ss.upsert(
                    "chart",
                    "slice_name",
                    chart.name,
                    {
                        "slice_name": chart.name,
                        "viz_type": chart.viz,
                        "datasource_id": ds_id,
                        "datasource_type": "table",
                        "params": json.dumps(params),
                        "description": MANAGED,
                        "dashboards": [dash_id],
                    },
                )
        ss.call(
            "PUT",
            f"/api/v1/dashboard/{dash_id}",
            json={"position_json": json.dumps(position(dash, chart_ids))},
        )
        url = f"{BASE}/superset/dashboard/{dash.slug}/"
        print(f"DASHBOARDS {dash.title}: {len(chart_ids)} charts -> {url}")
    defined = {c.name for d in DASHBOARDS for row in d.rows for c in row}
    for name in ss.prune_charts(defined):
        print(f"DASHBOARDS removed chart no longer defined: {name}")


if __name__ == "__main__":
    main()
