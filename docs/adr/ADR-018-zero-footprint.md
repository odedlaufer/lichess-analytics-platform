# ADR-018: Zero resting footprint

- Status: Accepted (PRD amendment, 2026-12-01)
- Date: 2026-12-01

## Context
The project is for GitHub and a portfolio, and runs on a laptop that is also used for other
work. After the 2013–2016 backfill and the first recent month, lichess held ~55 GB (lake
36.6 GB, ClickHouse 12 GB, images ~7 GB). Everything local is rebuildable from Lichess
(ADR-014); what has lasting value is the code, the measured results and the published site.

## Decisions
- **Nothing between sessions.** `make destroy` returns the project to the git checkout only:
  every container, volume, image and `data/` of this project is removed (other projects are
  untouched), then DQ-17 (`tools/destroy_check.py`) fails if anything is left.
- **Results live in the repo.** `make export-results` writes the `ops` tables (runs,
  reconciliation, benchmarks, DQ), games per month in the warehouse and the `make measure`
  reports to `docs/results/`, plus `summary.json` with the headline numbers. The README,
  the benchmark report and the GitHub Pages site are built from these files only.
- **Destroy exports first.** `make destroy` starts ClickHouse if needed and exports before
  deleting; if the export fails, nothing is deleted. The export never replaces a committed
  table with fewer rows (an empty or rebuilt stack), unless `FORCE=1`.
- **Measured, not kept.** 2013–2016 and the recent months are processed once, reconciled
  and measured; their data is then discarded.
- **Demo rebuilds it.** `make demo` (Phase 6) processes 2013-01..2013-03 plus one chunk of a
  recent month from a fresh clone, so every dashboard (including clocks and evals) shows real
  pipeline output; `make destroy` removes it again.

## Consequences
- Each session starts from nothing: images are pulled or built again (minutes) unless they
  are still present.
- Dashboards show demo data, not the full history; the full-history numbers are in
  `docs/results/` and on the site.
- `docs/results/` is exported data: the whitespace and end-of-file pre-commit hooks skip it.
