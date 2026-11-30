from bi.dashboards import (
    CONTINUOUS_UNTIL,
    DASHBOARDS,
    FORMER_NAMES,
    LIVE,
    LIVE_WINDOW,
    metric,
    position,
)


def test_every_row_fills_the_12_column_grid() -> None:
    for dash in DASHBOARDS:
        for row in dash.rows:
            assert sum(c.width for c in row) == 12, (dash.title, [c.name for c in row])


def test_chart_names_are_unique_across_dashboards() -> None:
    names = [c.name for d in DASHBOARDS for row in d.rows for c in row]
    assert len(names) == len(set(names))


def test_every_chart_reads_a_mart_or_core_table() -> None:
    """History dashboards read marts/core; only the live dashboard reads the live tables."""
    for dash in DASHBOARDS:
        allowed = ("live",) if dash is LIVE else ("marts", "core")
        for row in dash.rows:
            for chart in row:
                assert chart.table.split(".")[0] in allowed, chart.name


def test_layout_references_each_chart_once() -> None:
    dash = DASHBOARDS[0]
    ids = {c.name: i for i, c in enumerate(c for row in dash.rows for c in row)}
    pos = position(dash, ids)
    charts = [v for v in pos.values() if isinstance(v, dict) and v.get("type") == "CHART"]
    assert sorted(c["meta"]["chartId"] for c in charts) == sorted(ids.values())
    assert len(pos["GRID_ID"]["children"]) == len(dash.rows)


def test_sql_metric_shape() -> None:
    m = metric("White score", "SUM(x)")
    assert m["expressionType"] == "SQL"
    assert m["label"] == "White score"
    assert m["optionName"] == "metric_white_score"


def test_every_time_series_stops_before_the_gap() -> None:
    for dash in DASHBOARDS:
        for row in dash.rows:
            for chart in row:
                if chart.params.get("time_grain_sqla") == "P1M":
                    sqls = [f["sqlExpression"] for f in chart.params["adhoc_filters"]]
                    assert f"{chart.params['x_axis']} < '{CONTINUOUS_UNTIL}'" in sqls, chart.name


def test_bar_charts_have_no_time_filter() -> None:
    for dash in DASHBOARDS:
        for row in dash.rows:
            for chart in row:
                if chart.viz == "echarts_timeseries_bar":
                    sqls = [f["sqlExpression"] for f in chart.params["adhoc_filters"]]
                    assert not any(CONTINUOUS_UNTIL in s for s in sqls), chart.name


def test_former_names_are_not_current_names() -> None:
    current = {c.name for d in DASHBOARDS for row in d.rows for c in row}
    assert not current & set(FORMER_NAMES)


def test_live_series_are_per_minute_over_the_live_window() -> None:
    for row in LIVE.rows:
        for chart in row:
            if chart.viz == "echarts_timeseries_line":
                assert chart.params["time_grain_sqla"] == "PT1M", chart.name
                sqls = [f["sqlExpression"] for f in chart.params["adhoc_filters"]]
                assert any(f"INTERVAL {LIVE_WINDOW}" in s for s in sqls), chart.name
                assert not any(CONTINUOUS_UNTIL in s for s in sqls), chart.name


def test_no_metric_or_filter_contains_a_subquery() -> None:
    """Superset rejects custom SQL with sub-queries ("Custom SQL fields cannot contain ...")."""
    for dash in DASHBOARDS:
        for row in dash.rows:
            for chart in row:
                params = chart.params
                metrics = params.get("metrics", []) + [
                    params[k] for k in ("metric",) if k in params
                ]
                sqls = [m["sqlExpression"] for m in metrics if isinstance(m, dict)]
                sqls += [f["sqlExpression"] for f in params.get("adhoc_filters", [])]
                assert not any("SELECT" in s.upper() for s in sqls), chart.name
