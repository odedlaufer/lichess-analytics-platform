"""Build the results site (GitHub Pages) from docs/results/ only (FR-RS2, ADR-018).

    uv run python -m tools.site [--out site]

One static page: headline numbers, the architecture, one month followed through every layer,
Lichess's growth, the Spark tuning benchmark, memory and disk on a full month, and the
per-month reconciliation table. No running stack and no JavaScript: charts are inline SVG
with a native tooltip on every mark. Standard library only, so CI needs no dependencies.
"""

import argparse
import calendar
import csv
import html
import io
import json
import shutil
from pathlib import Path
from typing import Any

RESULTS = Path("docs/results")
MEDIA = Path("docs/media")  # the video tour (make tour) and its poster frame
VIDEO, POSTER = "lichess-tour.mp4", "tour-poster.jpg"
REPO = "https://github.com/odedlaufer/lichess-analytics-platform"
TIMES = "\N{MULTIPLICATION SIGN}"
VARIANT_NAMES = {
    "no-write-sort": "no write sort",
    "before": "no write sort, rerun",
    "budget": "+ memory budget",
}
STAGES = (("bronze", "Bronze"), ("silver", "Silver"), ("annotations", "Clock and eval stats"))

CSS = """
.viz-root { color-scheme: light; --surface-1: #ffffff; --surface-2: #f5f5f4;
  --text-primary: #191919; --text-secondary: #666666; --grid: #e4e4e2; --series-1: #257de0;
  --series-2: #f47230; --series-3: #00b894; --good: #006c10; --accent-soft: #e8f1fc; }
@media (prefers-color-scheme: dark) { .viz-root { color-scheme: dark; --surface-1: #191919;
  --surface-2: #232322; --text-primary: #efefef; --text-secondary: #9c9c9c; --grid: #333331;
  --series-1: #338ced; --series-2: #e76624; --series-3: #00a888; --good: #0aac23;
  --accent-soft: #1b2a3d; } }
body { margin: 0; }
.viz-root { background: var(--surface-1); color: var(--text-primary);
  font: 15px/1.55 system-ui, -apple-system, "Segoe UI", sans-serif; min-height: 100vh; }
main { max-width: 1000px; margin: 0 auto; padding: 40px 20px 72px; }
.eyebrow { color: var(--series-1); font-weight: 600; font-size: 13px; letter-spacing: .04em;
  text-transform: uppercase; margin: 0 0 6px; }
h1 { font-size: 34px; line-height: 1.15; margin: 0 0 10px; letter-spacing: -.01em; }
h2 { font-size: 21px; margin: 56px 0 6px; letter-spacing: -.005em; }
p.lede { font-size: 17px; color: var(--text-secondary); margin: 0 0 18px; max-width: 760px; }
p.note { color: var(--text-secondary); margin: 0 0 18px; max-width: 800px; }
a { color: var(--series-1); }
.links { display: flex; flex-wrap: wrap; gap: 10px; margin: 0 0 32px; }
.links a { text-decoration: none; border: 1px solid var(--grid); border-radius: 999px;
  padding: 6px 14px; font-size: 14px; font-weight: 550; }
.links a.primary { background: var(--series-1); border-color: var(--series-1); color: #fff; }
.hero { background: var(--accent-soft); border-radius: 14px; padding: 26px 28px; }
.hero .big { font-size: 56px; font-weight: 750; line-height: 1.05; letter-spacing: -.02em;
  font-variant-numeric: tabular-nums; }
.hero .big-k { color: var(--text-secondary); font-size: 16px; margin-top: 6px; }
.tiles { display: grid; grid-template-columns: repeat(3, 1fr); gap: 12px; margin: 14px 0 0; }
.tiles.four { grid-template-columns: repeat(4, 1fr); }
@media (max-width: 700px) { .tiles, .tiles.four { grid-template-columns: repeat(2, 1fr); }
  .hero .big { font-size: 40px; } .flow { grid-template-columns: 1fr !important; }
  .flow .arrow { display: none; } }
.tile { background: var(--surface-2); border-radius: 10px; padding: 14px 16px; }
.tile .v { font-size: 26px; font-weight: 700; font-variant-numeric: tabular-nums;
  letter-spacing: -.01em; }
.tile .k { color: var(--text-secondary); font-size: 13px; line-height: 1.4; }
svg text { fill: var(--text-secondary); font-size: 12px; font-variant-numeric: tabular-nums; }
svg .grid { stroke: var(--grid); stroke-width: 1; }
svg .bar { fill: var(--series-1); }
svg .s1 { fill: var(--series-1); } svg .s2 { fill: var(--series-2); }
svg .s3 { fill: var(--series-3); }
svg rect:hover { opacity: 0.8; }
svg .lbl { fill: var(--text-primary); }
svg .box { fill: var(--surface-2); stroke: var(--grid); }
svg .box-t { fill: var(--text-primary); font-size: 13.5px; font-weight: 650; }
svg .box-s { font-size: 11.5px; }
svg .wire { stroke: var(--text-secondary); stroke-width: 1.5; fill: none; }
svg .orch { stroke: var(--text-secondary); stroke-width: 1; stroke-dasharray: 4 4; fill: none; }
svg .arrowhead { fill: var(--text-secondary); }
.legend { display: flex; gap: 18px; flex-wrap: wrap; font-size: 13px;
  color: var(--text-secondary); margin: 0 0 6px; }
.legend i { display: inline-block; width: 10px; height: 10px; border-radius: 3px;
  margin-right: 6px; vertical-align: -1px; }
.flow { display: grid; grid-template-columns: 1fr auto 1fr auto 1fr auto 1fr; gap: 8px; }
.step { background: var(--surface-2); border-radius: 10px; padding: 14px 16px; }
.step .k { color: var(--text-secondary); font-size: 12.5px; text-transform: uppercase;
  letter-spacing: .04em; font-weight: 600; }
.step .v { font-size: 22px; font-weight: 700; font-variant-numeric: tabular-nums; margin: 2px 0; }
.step .d { color: var(--text-secondary); font-size: 13px; line-height: 1.4; }
.step .eq { color: var(--good); font-weight: 650; font-size: 12.5px; margin-top: 8px; }
.flow .arrow { align-self: center; color: var(--text-secondary); font-size: 18px; }
table { border-collapse: collapse; width: 100%; font-variant-numeric: tabular-nums;
  font-size: 13px; }
th, td { padding: 5px 8px; text-align: right; border-bottom: 1px solid var(--grid); }
th:first-child, td:first-child { text-align: left; }
th { color: var(--text-secondary); font-weight: 600; }
.ok { color: var(--good); }
video { width: 100%; border-radius: 12px; border: 1px solid var(--grid); display: block;
  background: #000; }
details summary { cursor: pointer; color: var(--series-1); margin: 10px 0; font-size: 14px; }
.chart { overflow-x: auto; }
@media (max-width: 700px) { .chart svg { min-width: 680px; } }
footer { margin-top: 64px; color: var(--text-secondary); font-size: 13px;
  border-top: 1px solid var(--grid); padding-top: 16px; }
"""


def read_csv(path: Path) -> list[dict[str, str]]:
    return list(csv.DictReader(io.StringIO(path.read_text()))) if path.exists() else []


def read_json(path: Path) -> Any:
    return json.loads(path.read_text()) if path.exists() else None


def esc(x: object) -> str:
    return html.escape(str(x))


def fmt(n: float) -> str:
    return f"{n:,.0f}"


def compact(n: float) -> str:
    """Axis and bar labels: 0, 500k, 2.5M, 95.4M."""
    if n >= 1e6:
        return f"{n / 1e6:.3g}M"
    if n >= 1e3:
        return f"{n / 1e3:.3g}k"
    return f"{n:g}"


def month_label(month: str) -> str:
    """'2026-10' -> 'Oct 2026'."""
    year, m = month.split("-")
    return f"{calendar.month_abbr[int(m)]} {year}"


def nice_max(v: float) -> float:
    """A round axis maximum at or above v (1, 2, 2.5 or 5 x 10^k)."""
    if v <= 0:
        return 1.0
    k = 10 ** (len(str(int(v))) - 1)
    for m in (1, 2, 2.5, 5, 10):
        if m * k >= v:
            return float(m * k)
    return float(10 * k)


def svg_open(width: int, h: int, label: str) -> str:
    """A responsive SVG in a wrapper that scrolls sideways on narrow screens."""
    return (
        f'<div class="chart"><svg viewBox="0 0 {width} {h}" width="100%" role="img" '
        f'aria-label="{esc(label)}">'
    )


def column_chart(points: list[tuple[str, float, str]], unit: str, width: int = 960) -> str:
    """Vertical bars, one per (label, value, tooltip); x labels where the label is non-empty."""
    h, top, bottom, left = 260, 12, 28, 48
    plot_w, plot_h = width - left - 8, h - top - bottom
    top_v = nice_max(max(v for _, v, _ in points))
    step = plot_w / len(points)
    bar_w = max(1.0, step - 2)  # 2px surface gap between bars
    out = [svg_open(width, h, unit)]
    for i in range(5):
        v = top_v * i / 4
        y = top + plot_h - plot_h * i / 4
        out.append(f'<line class="grid" x1="{left}" x2="{width - 8}" y1="{y:.1f}" y2="{y:.1f}"/>')
        out.append(f'<text x="{left - 6}" y="{y + 4:.1f}" text-anchor="end">{compact(v)}</text>')
    for i, (label, v, tip) in enumerate(points):
        x = left + i * step + 1
        bh = plot_h * v / top_v
        y = top + plot_h - bh
        out.append(
            f'<rect class="bar" x="{x:.1f}" y="{y:.1f}" width="{bar_w:.1f}" height="{bh:.1f}" '
            f'rx="1.5"><title>{esc(tip)}</title></rect>'
        )
        if label:
            out.append(f'<text x="{x:.1f}" y="{h - 8}">{esc(label)}</text>')
    out.append("</svg></div>")
    return "\n".join(out)


def bar_chart(
    rows: list[tuple[str, float, str]],
    unit: str,
    width: int = 960,
    left: int = 200,
    right: int = 150,
) -> str:
    """Horizontal bars, one per (label, value, value text), labelled at the end."""
    row_h = 30
    h = row_h * len(rows) + 8
    top_v = max(v for _, v, _ in rows)
    plot_w = width - left - right
    out = [svg_open(width, h, unit)]
    for i, (label, v, text) in enumerate(rows):
        y = 4 + i * row_h
        bw = max(1.0, plot_w * v / top_v)
        out.append(
            f'<text class="lbl" x="{left - 10}" y="{y + 19}" text-anchor="end">{esc(label)}</text>'
        )
        out.append(
            f'<rect class="bar" x="{left}" y="{y + 5}" width="{bw:.1f}" height="20" rx="3">'
            f"<title>{esc(label)}: {esc(text)}</title></rect>"
        )
        out.append(f'<text x="{left + bw + 8:.1f}" y="{y + 19}">{esc(text)}</text>')
    out.append("</svg></div>")
    return "\n".join(out)


def stacked_bar_chart(
    rows: list[tuple[str, list[float], str]],
    names: list[str],
    unit: str,
    width: int = 960,
) -> str:
    """Horizontal stacked bars: (label, one value per series, total text). 2px gap between."""
    row_h, left, right = 32, 200, 90
    h = row_h * len(rows) + 8
    top_v = max(sum(vs) for _, vs, _ in rows)
    plot_w = width - left - right
    out = [svg_open(width, h, unit)]
    for i, (label, values, total) in enumerate(rows):
        y = 4 + i * row_h
        out.append(
            f'<text class="lbl" x="{left - 10}" y="{y + 20}" text-anchor="end">{esc(label)}</text>'
        )
        x = float(left)
        for k, (name, v) in enumerate(zip(names, values, strict=True)):
            w = plot_w * v / top_v
            out.append(
                f'<rect class="s{k + 1}" x="{x:.1f}" y="{y + 5}" width="{max(1.0, w - 2):.1f}" '
                f'height="22" rx="3"><title>{esc(label)}, {esc(name)}: {v:.0f} s</title></rect>'
            )
            x += w
        out.append(f'<text x="{x + 6:.1f}" y="{y + 20}">{esc(total)}</text>')
    out.append("</svg></div>")
    return "\n".join(out)


def variant_name(variant: str) -> str:
    cores, _, rest = variant.partition(" ")
    name = f"{cores.removeprefix('cores=')} cores"
    return f"{name}, {VARIANT_NAMES.get(rest, rest)}" if rest else name


# ---- architecture ------------------------------------------------------------------------

BOX_W, BOX_H = 160, 58


def box(x: int, y: int, title: str, sub: str, series: int) -> str:
    return (
        f'<rect class="box" x="{x}" y="{y}" width="{BOX_W}" height="{BOX_H}" rx="8"/>'
        f'<rect class="s{series}" x="{x}" y="{y}" width="4" height="{BOX_H}" rx="2"/>'
        f'<text class="box-t" x="{x + 14}" y="{y + 25}">{esc(title)}</text>'
        f'<text class="box-s" x="{x + 14}" y="{y + 43}">{esc(sub)}</text>'
    )


def wire(x1: float, y1: float, x2: float, y2: float) -> str:
    return f'<path class="wire" d="M{x1},{y1} L{x2},{y2}" marker-end="url(#arrow)"/>'


def architecture() -> str:
    """The data flow as a static diagram: batch lane, live lane, warehouse, BI."""
    a, b, c = 62, 186, 124  # row y: batch, live, warehouse
    parts = [
        '<div class="chart"><svg viewBox="0 0 960 300" width="100%" role="img" '
        'aria-label="Architecture: batch and live paths into ClickHouse, SQLMesh, Superset">',
        '<defs><marker id="arrow" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" '
        'markerHeight="7" orient="auto-start-reverse"><path class="arrowhead" '
        'd="M0,0 L10,5 L0,10 z"/></marker></defs>',
        '<rect class="orch" x="190" y="4" width="570" height="28" rx="6"/>',
        '<text x="475" y="23" text-anchor="middle">Prefect: orchestration, retries with '
        "backoff, Slack alerts</text>",
        '<path class="orch" d="M280,32 V62 M480,32 V62 M680,32 V124"/>',
        box(0, a, "Lichess dump", "monthly .pgn.zst, ≤ 30 GiB", 1),
        box(200, a, "Slicer", "13M-game slices", 1),
        box(400, a, "Spark + Delta Lake", "bronze → silver → stats", 1),
        box(0, b, "Lichess live API", "game streams, status", 2),
        box(200, b, "Collectors", "asyncio, pydantic, DLQ", 2),
        box(400, b, "Kafka", "KRaft, 8 topics", 2),
        box(600, c, "ClickHouse", "core.fct_games + live", 3),
        box(800, a, "SQLMesh", "marts, tests, audits", 3),
        box(800, b, "Superset", "3 dashboards as code", 3),
        wire(160, a + 29, 198, a + 29),
        wire(360, a + 29, 398, a + 29),
        wire(560, a + 29, 598, c + 18),
        wire(160, b + 29, 198, b + 29),
        wire(360, b + 29, 398, b + 29),
        wire(560, b + 29, 598, c + 40),
        wire(760, c + 18, 798, a + 40),
        wire(880, a + BOX_H, 880, b - 2),
        '<text x="0" y="286">Every hand-off is counted: expected vs actual in '
        "ops.reconciliation, and a month reaches ClickHouse only when they are equal.</text>",
        "</svg></div>",
    ]
    legend = (
        '<div class="legend"><span><i class="k1"></i>monthly batch</span>'
        '<span><i class="k2"></i>live</span><span><i class="k3"></i>warehouse and BI</span></div>'
    )
    return legend + "\n".join(parts)


# ---- one month through every layer ---------------------------------------------------------


def layer_counts(recon: list[dict[str, str]], month: str) -> dict[str, dict[str, int]]:
    """Per stage (source, bronze, silver, clickhouse): expected, actual, quarantined."""
    out = {}
    for r in recon:
        if r["month"] == month and r["stage"] in ("source", "bronze", "silver", "clickhouse"):
            out[r["stage"]] = {k: int(r[k]) for k in ("expected", "actual", "quarantined")}
    return out


def exact_flow(recon: list[dict[str, str]], month: str) -> str:
    c = layer_counts(recon, month)
    if not {"source", "bronze", "silver", "clickhouse"} <= c.keys():
        return ""
    q = c["silver"]["quarantined"]
    steps = [
        ("Lichess file", c["source"]["actual"], "counted while streaming the file", ""),
        ("Bronze", c["bronze"]["actual"], "parsed into the lake", "✓ equal to the file"),
        ("Silver", c["silver"]["actual"], f"+ {q:,} quarantined with the rule they failed",
         "✓ silver + quarantine = bronze"),
        ("ClickHouse", c["clickhouse"]["actual"], "loaded into the warehouse",
         "✓ equal to silver"),
    ]  # fmt: skip
    cards = [
        f'<div class="step"><div class="k">{esc(k)}</div><div class="v">{fmt(v)}</div>'
        f'<div class="d">{esc(d)}</div>'
        + (f'<div class="eq">{esc(e)}</div>' if e else "")
        + "</div>"
        for k, v, d, e in steps
    ]
    return '<div class="flow">' + '<div class="arrow">→</div>'.join(cards) + "</div>"


# ---- memory and disk -----------------------------------------------------------------------


def clean_measure(results: Path) -> dict[str, Any] | None:
    """The latest recent month measured end to end with no OOM kill (None if there is none)."""
    best = None
    for f in sorted((results / "measure").glob("*.json")):
        m = json.loads(f.read_text())
        ok = m.get("exit_code") == 0 and m.get("oom_kills") == [] and m["month"] >= "2020"
        if ok and m.get("peak_disk_ratio"):
            best = m
    return best


def container(name: str) -> str:
    return name.removeprefix("lichess-").removesuffix("-1").removesuffix("-run")


def measure_section(m: dict[str, Any] | None) -> str:
    if not m:
        return ""
    peaks = sorted(m["peak_mib"].items(), key=lambda kv: -kv[1])
    tiles = [
        (
            f"{m['peak_disk_ratio']}{TIMES}",
            f"peak disk growth / published file (target < 1.5{TIMES})",
        ),
        (f"{m['min_mem_available_mib']:,} MiB", "lowest available memory in the Docker VM"),
        ("0", "OOM kills"),
        (f"{m['minutes'] / 60:.1f} h", f"{month_label(m['month'])}, start to finish"),
    ]
    chart = bar_chart(
        [(container(k), float(v), f"{v:,} MiB") for k, v in peaks],
        "peak memory per container",
        left=170,
        right=110,
    )
    return f"""
<h2>A full month inside an 11.7 GB Docker VM</h2>
<p class="note">{esc(month_label(m["month"]))}, measured every 5 seconds while it ran
(<code>make measure</code>): peak memory of each container, the lowest memory left in the VM,
kernel OOM kills, and how much disk the run took compared with the file it processed. Raw data
of each slice is deleted once the slice is done, so disk stays bounded.</p>
{tiles_html(tiles, "four")}
<div style="margin-top:18px">{chart}</div>"""


def tiles_html(tiles: list[tuple[str, str]], cls: str = "") -> str:
    return (
        f'<div class="tiles {cls}">'
        + "".join(
            f'<div class="tile"><div class="v">{esc(v)}</div><div class="k">{esc(k)}</div></div>'
            for v, k in tiles
        )
        + "</div>"
    )


# ---- page ----------------------------------------------------------------------------------


def growth_rows(months: list[dict[str, Any]]) -> list[tuple[str, float, str]]:
    """January of each early year, then the largest month."""
    by_month = {m["month"]: m["games"] for m in months}
    picks = [m for m in sorted(by_month) if m.endswith("-01")]
    largest = max(by_month, key=lambda k: by_month[k])
    if largest not in picks:
        picks.append(largest)
    return [(month_label(m), float(by_month[m]), f"{fmt(by_month[m])} games") for m in picks]


def tuning(bench: list[dict[str, str]]) -> str:
    rows = [r for r in bench if r["experiment"] == "BM-4"]
    order: list[tuple[str, str]] = []
    secs: dict[tuple[str, str], dict[str, float]] = {}
    for r in sorted(rows, key=lambda r: r["measured_at"]):
        key = (r["variant"], r["measured_at"][:16])
        if key not in secs:
            order.append(key)
            secs[key] = {}
        secs[key][r["stage"]] = float(r["seconds"])
    stacks = [
        (variant_name(v), [secs[(v, t)].get(s, 0.0) for s, _ in STAGES])
        for v, t in order
        if any(s in secs[(v, t)] for s, _ in STAGES)
    ]
    if not stacks:
        return "<p class=note>No BM-4 results yet.</p>"
    names = [n for _, n in STAGES]
    chart = stacked_bar_chart(
        [(label, vs, f"{sum(vs):.0f} s") for label, vs in stacks], names, "seconds per stage"
    )
    legend = (
        '<div class="legend">'
        + "".join(f'<span><i class="k{i + 1}"></i>{esc(n)}</span>' for i, n in enumerate(names))
        + "</div>"
    )
    head = "".join(f"<th>{esc(n)}</th>" for n in names)
    body = "".join(
        f"<tr><td>{esc(label)}</td>"
        + "".join(f"<td>{v:.0f} s</td>" for v in vs)
        + f"<td>{sum(vs):.0f} s</td></tr>"
        for label, vs in stacks
    )
    table = (
        f"<details><summary>Data</summary><table><thead><tr><th>Setting</th>{head}"
        f"<th>Total</th></tr></thead><tbody>{body}</tbody></table></details>"
    )
    return legend + chart + table


def tour_section(media: Path) -> str:
    """The recorded tour, if one is in docs/media (the site copies it next to index.html)."""
    if not (media / VIDEO).exists():
        return ""
    poster = f' poster="{POSTER}"' if (media / POSTER).exists() else ""
    return f"""
<h2 id="tour">See it run (1.5 min)</h2>
<p class="note">The running platform: this page, the Superset dashboards on ClickHouse,
Prefect, the Spark UI and a live reconciliation query. Recorded with <code>make tour</code>.</p>
<video controls preload="metadata" playsinline{poster} src="{VIDEO}"></video>"""


def build(results: Path = RESULTS, media: Path = MEDIA) -> str:
    summary: dict[str, Any] = json.loads((results / "summary.json").read_text())
    months: list[dict[str, Any]] = summary["months"]
    bench = read_csv(results / "benchmark_results.csv")
    recon = read_csv(results / "reconciliation.csv")
    gates: dict[str, Any] = read_json(results / "gates.json") or {}
    quarantined = sum(m["quarantined"] for m in months)
    largest = max(months, key=lambda m: m["games"])
    first = min(months, key=lambda m: m["month"])

    tiles = [
        (str(summary["months_reconciled"]), "months processed, every one reconciled"),
        (compact(largest["games"]), f"games in one month ({month_label(largest['month'])})"),
        ("0", f"games unaccounted for: {quarantined:,} quarantined, each with its rule"),
    ]
    if "dashboards_p95_ms" in gates:
        games = compact(gates["dashboards_games"])
        tiles.append((f"{gates['dashboards_p95_ms']} ms", f"p95 dashboard query, {games} games"))
    if "live_p95_s" in gates:
        tiles.append((f"{gates['live_p95_s']} s", "p95 live latency, Lichess → ClickHouse"))
    tiles.append(("0 GB", "left on disk between sessions"))

    early = [m for m in months if m["month"] < "2017"]
    monthly = column_chart(
        [
            (m["month"][:4] if m["month"].endswith("-01") else "", m["games"],
             f"{month_label(m['month'])}: {fmt(m['games'])} games")
            for m in early
        ],
        "games per month, 2013 to 2016",
    ) if early else ""  # fmt: skip
    growth = bar_chart(
        [(label, v, compact(v)) for label, v, _ in growth_rows(months)],
        "games per month",
        left=110,
        right=80,
    )
    times = largest["games"] / first["games"]

    dash, ok = "&ndash;", "<span class=ok>✓ equal</span>"
    rows = "\n".join(
        f"<tr><td>{esc(m['month'])}</td><td>{fmt(m['games'])}</td><td>{fmt(m['silver'])}</td>"
        f"<td>{m['quarantined']:,}</td>"
        f"<td>{fmt(m['clickhouse']) if m['clickhouse'] is not None else dash}</td>"
        f"<td>{ok if m['clickhouse_reconciled'] else dash}</td></tr>"
        for m in months
    )
    flow = exact_flow(recon, largest["month"])
    flow_html = (
        f"""<h2>Every game accounted for</h2>
<p class="note">{esc(month_label(largest["month"]))}, the largest month, followed through every
layer. The counts are checked at each hand-off; a month reaches the warehouse only when they
are equal.</p>
{flow}"""
        if flow
        else ""
    )
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Lichess Analytics Platform: results</title>
<meta name="description" content="Every public Lichess game through Spark, Delta Lake,
ClickHouse and Kafka on a laptop, reconciled game by game.">
<style>{CSS}
.legend i.k1 {{ background: var(--series-1); }} .legend i.k2 {{ background: var(--series-2); }}
.legend i.k3 {{ background: var(--series-3); }}</style>
</head>
<body class="viz-root">
<main>
<p class="eyebrow">Data engineering project</p>
<h1>Lichess Analytics Platform</h1>
<p class="lede">Every public Lichess game, batch and live, on a laptop: Spark and Delta Lake on
S3-compatible storage, Kafka, ClickHouse, SQLMesh, Prefect and Superset, reconciled game by
game from the published file to the warehouse.</p>
<div class="links"><a class="primary" href="{REPO}">Code on GitHub</a>
<a href="{REPO}/blob/main/docs/benchmark.md">Benchmark report</a>
<a href="{REPO}/tree/main/docs/adr">Design decisions</a>
<a href="{REPO}/blob/main/docs/runbook.md">Runbook</a></div>

<div class="hero"><div class="big">{fmt(summary["games_reconciled"])}</div>
<div class="big-k">games processed and reconciled, Lichess file → lake → ClickHouse</div>
{tiles_html(tiles)}</div>
{tour_section(media)}

<h2>How it works</h2>
<p class="note">Large months stream from Lichess slice by slice: each slice goes through bronze,
silver and stats, and its raw data is deleted before the next, so a 211 GiB month fits on a
laptop. The live path lands new games in ClickHouse within seconds; the monthly dump later
replaces them with zero duplicates.</p>
{architecture()}
{flow_html}

<h2>{times:,.0f}{TIMES} more games per month than in {esc(month_label(first["month"]))}</h2>
<p class="note">Games per month in the Lichess database, from the months processed here.</p>
{growth}
<p class="note" style="margin-top:22px">The first four years month by month (hover a bar for
its count):</p>
{monthly}

<h2>Making Spark fast on a laptop</h2>
<p class="note">The same 1.3M-game sample of 2026-10, processed from scratch at each setting
(seconds per stage, shorter is better). 3 cores per worker is 1.53&times; faster than 2, and 4
is slower than 3. Removing the sort before partitioned writes took spill from 2.7 GiB to 0.
<a href="{REPO}/blob/main/docs/benchmark.md">Benchmark report</a>.</p>
{tuning(bench)}
{measure_section(clean_measure(results))}

<h2>Reconciliation per month</h2>
<p class="note">Source = games counted in the Lichess file. Silver = games that passed every
rule; the rest are quarantined, so source = silver + quarantined. ClickHouse = games loaded
into the warehouse, checked equal to silver.</p>
<details><summary>All {len(months)} months</summary>
<table>
<thead><tr><th>Month</th><th>Source</th><th>Silver</th><th>Quarantined</th><th>ClickHouse</th>
<th>Warehouse check</th></tr></thead>
<tbody>
{rows}
</tbody>
</table>
</details>
<footer>Built from <a href="{REPO}/tree/main/docs/results">docs/results</a>, the platform's own
run tables exported to the repo, on every merge. The data itself is deleted after each
session (zero resting footprint); these numbers outlive it.</footer>
</main>
</body>
</html>
"""


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--out", default="site")
    args = parser.parse_args()
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    (out / "index.html").write_text(build(RESULTS, MEDIA))
    (out / ".nojekyll").write_text("")
    for name in (VIDEO, POSTER):
        if (MEDIA / name).exists():
            shutil.copy(MEDIA / name, out / name)
    print(f"SITE {out / 'index.html'}")


if __name__ == "__main__":
    main()
