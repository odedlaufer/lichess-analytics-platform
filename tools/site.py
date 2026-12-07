"""Build the results site (GitHub Pages) from docs/results/ only (FR-RS2, ADR-018).

    uv run python -m tools.site [--out site]

One static page: headline numbers, games per month, the Spark tuning benchmark, and the
per-month reconciliation table. No running stack is needed, and no JavaScript: charts are
inline SVG with a native tooltip on every bar.
"""

import argparse
import csv
import html
import io
import json
from pathlib import Path
from typing import Any

RESULTS = Path("docs/results")
REPO = "https://github.com/odedlaufer/lichess-analytics-platform"
VARIANT_NAMES = {
    "no-write-sort": "no write sort",
    "before": "no write sort, rerun",
    "budget": "+ memory budget",
}

CSS = """
.viz-root { color-scheme: light; --surface-1: #ffffff; --surface-2: #f5f5f4;
  --text-primary: #191919; --text-secondary: #666666; --grid: #e4e4e2; --series-1: #257de0;
  --good: #008a17; }
@media (prefers-color-scheme: dark) { .viz-root { color-scheme: dark; --surface-1: #191919;
  --surface-2: #232322; --text-primary: #efefef; --text-secondary: #9c9c9c; --grid: #333331;
  --series-1: #338ced; --good: #0aac23; } }
body { margin: 0; }
.viz-root { background: var(--surface-1); color: var(--text-primary);
  font: 15px/1.5 system-ui, -apple-system, "Segoe UI", sans-serif; min-height: 100vh; }
main { max-width: 960px; margin: 0 auto; padding: 32px 20px 64px; }
h1 { font-size: 28px; margin: 0 0 4px; }
h2 { font-size: 19px; margin: 40px 0 4px; }
p.lede, p.note { color: var(--text-secondary); margin: 0 0 16px; }
a { color: var(--series-1); }
.tiles { display: grid; grid-template-columns: repeat(auto-fit, minmax(200px, 1fr)); gap: 12px;
  margin: 24px 0 8px; }
.tile { background: var(--surface-2); border-radius: 8px; padding: 14px 16px; }
.tile .v { font-size: 26px; font-weight: 650; font-variant-numeric: tabular-nums; }
.tile .k { color: var(--text-secondary); font-size: 13px; }
svg text { fill: var(--text-secondary); font-size: 12px; font-variant-numeric: tabular-nums; }
svg .grid { stroke: var(--grid); stroke-width: 1; }
svg .bar { fill: var(--series-1); }
svg .bar:hover { opacity: 0.75; }
svg .lbl { fill: var(--text-primary); }
table { border-collapse: collapse; width: 100%; font-variant-numeric: tabular-nums;
  font-size: 13px; }
th, td { padding: 5px 8px; text-align: right; border-bottom: 1px solid var(--grid); }
th:first-child, td:first-child { text-align: left; }
th { color: var(--text-secondary); font-weight: 600; }
.ok { color: var(--good); }
details summary { cursor: pointer; color: var(--series-1); margin: 8px 0; }
"""


def read_csv(path: Path) -> list[dict[str, str]]:
    return list(csv.DictReader(io.StringIO(path.read_text()))) if path.exists() else []


def esc(x: object) -> str:
    return html.escape(str(x))


def fmt(n: float) -> str:
    return f"{n:,.0f}"


def compact(n: float) -> str:
    """Axis label: 0, 250k, 1M, 1.5M."""
    if n >= 1e6:
        return f"{n / 1e6:g}M"
    if n >= 1e3:
        return f"{n / 1e3:g}k"
    return f"{n:g}"


def nice_max(v: float) -> float:
    """A round axis maximum at or above v (1, 2, 2.5 or 5 x 10^k)."""
    if v <= 0:
        return 1.0
    k = 10 ** (len(str(int(v))) - 1)
    for m in (1, 2, 2.5, 5, 10):
        if m * k >= v:
            return float(m * k)
    return float(10 * k)


def column_chart(points: list[tuple[str, float, str]], unit: str, width: int = 920) -> str:
    """Vertical bars, one per (label, value, tooltip); x labels where the label is non-empty."""
    h, top, bottom, left = 260, 12, 28, 48
    plot_w, plot_h = width - left - 8, h - top - bottom
    top_v = nice_max(max(v for _, v, _ in points))
    step = plot_w / len(points)
    bar_w = max(1.0, step - 2)  # 2px surface gap between bars
    out = [f'<svg viewBox="0 0 {width} {h}" width="100%" role="img" aria-label="{esc(unit)}">']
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
    out.append("</svg>")
    return "\n".join(out)


def bar_chart(rows: list[tuple[str, float, str]], unit: str, width: int = 920) -> str:
    """Horizontal bars, one per (label, value, value text), labelled at the end."""
    row_h, left, right = 30, 200, 150
    h = row_h * len(rows) + 8
    top_v = max(v for _, v, _ in rows)
    plot_w = width - left - right
    out = [f'<svg viewBox="0 0 {width} {h}" width="100%" role="img" aria-label="{esc(unit)}">']
    for i, (label, v, text) in enumerate(rows):
        y = 4 + i * row_h
        bw = plot_w * v / top_v
        out.append(
            f'<text class="lbl" x="{left - 10}" y="{y + 19}" text-anchor="end">{esc(label)}</text>'
        )
        out.append(
            f'<rect class="bar" x="{left}" y="{y + 5}" width="{bw:.1f}" height="20" rx="3">'
            f"<title>{esc(label)}: {esc(text)}</title></rect>"
        )
        out.append(f'<text x="{left + bw + 8:.1f}" y="{y + 19}">{esc(text)}</text>')
    out.append("</svg>")
    return "\n".join(out)


def variant_name(variant: str) -> str:
    cores, _, rest = variant.partition(" ")
    name = f"{cores.removeprefix('cores=')} cores"
    return f"{name}, {VARIANT_NAMES.get(rest, rest)}" if rest else name


def build(results: Path = RESULTS) -> str:
    summary: dict[str, Any] = json.loads((results / "summary.json").read_text())
    months: list[dict[str, Any]] = summary["months"]
    bench = read_csv(results / "benchmark_results.csv")
    quarantined = sum(m["quarantined"] for m in months)
    largest = max(months, key=lambda m: m["games"])
    tiles = [
        (fmt(summary["games_reconciled"]), "games reconciled, Lichess file → ClickHouse"),
        (str(summary["months_reconciled"]), "months processed and reconciled"),
        (fmt(largest["games"]), f"games in the largest month ({largest['month']})"),
        (f"{quarantined:,}", "games quarantined, each with the rule it failed"),
    ]

    early = [m for m in months if m["month"] < "2017"]
    monthly = column_chart(
        [
            (m["month"][:4] if m["month"].endswith("-01") else "", m["games"],
             f"{m['month']}: {fmt(m['games'])} games")
            for m in early
        ],
        "games per month, 2013 to 2016",
    )  # fmt: skip

    slices = [r for r in bench if r["experiment"] == "BM-4" and r["stage"] == "slice"]
    slices.sort(key=lambda r: r["measured_at"])
    tuning = bar_chart(
        [
            (variant_name(r["variant"]), float(r["seconds"]),
             f"{float(r['seconds']):.0f} s · {float(r['raw_mib_per_s']):.1f} MiB/s")
            for r in slices
        ],
        "seconds per sample slice",
    ) if slices else "<p class=note>No BM-4 results yet.</p>"  # fmt: skip

    dash, ok = "&ndash;", "<span class=ok>✓ equal</span>"
    rows = "\n".join(
        f"<tr><td>{esc(m['month'])}</td><td>{fmt(m['games'])}</td><td>{fmt(m['silver'])}</td>"
        f"<td>{m['quarantined']:,}</td>"
        f"<td>{fmt(m['clickhouse']) if m['clickhouse'] is not None else dash}</td>"
        f"<td>{ok if m['clickhouse_reconciled'] else dash}</td></tr>"
        for m in months
    )
    tile_html = "\n".join(
        f'<div class="tile"><div class="v">{esc(v)}</div><div class="k">{esc(k)}</div></div>'
        for v, k in tiles
    )
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Lichess Analytics Platform: results</title>
<style>{CSS}</style>
</head>
<body class="viz-root">
<main>
<h1>Lichess Analytics Platform</h1>
<p class="lede">Every public Lichess game, processed on a laptop with Spark, Delta Lake,
ClickHouse, Kafka, SQLMesh, Prefect and Superset, and reconciled game by game from the
published file to the warehouse. These numbers come from the platform's own run tables,
exported to <a href="{REPO}/tree/main/docs/results">docs/results</a>.
<a href="{REPO}">Code and design decisions on GitHub</a>.</p>
<div class="tiles">{tile_html}</div>

<h2>Games per month, 2013&ndash;2016</h2>
<p class="note">Lichess's growth in its first four years. Recent months are ~95M games each:
see the table below. Hover a bar for its count.</p>
{monthly}

<h2>Spark tuning on a real sample</h2>
<p class="note">The same 1.3M-game sample of 2026-10, processed from scratch at each setting
(bronze, silver and annotations; seconds, shorter is better), cores per Spark worker. 3 cores
is 1.53&times; faster than 2; 4 is slower than 3. Removing the sort before partitioned writes
took spill from 2.7 GiB to 0. <a href="{REPO}/blob/main/docs/benchmark.md">Benchmark report</a>.</p>
{tuning}

<h2>Reconciliation per month</h2>
<p class="note">Source = games counted in the Lichess file. Silver = games that passed every
rule; the rest are quarantined, so source = silver + quarantined. ClickHouse = games loaded
into the warehouse, checked equal to silver before a month is loaded.</p>
<details open><summary>{len(months)} months</summary>
<table>
<thead><tr><th>Month</th><th>Source</th><th>Silver</th><th>Quarantined</th><th>ClickHouse</th>
<th>Warehouse check</th></tr></thead>
<tbody>
{rows}
</tbody>
</table>
</details>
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
    (out / "index.html").write_text(build(RESULTS))
    (out / ".nojekyll").write_text("")
    print(f"SITE {out / 'index.html'}")


if __name__ == "__main__":
    main()
