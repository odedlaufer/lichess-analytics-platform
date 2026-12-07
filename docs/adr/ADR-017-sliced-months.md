# ADR-017: Large months are processed slice by slice

- Status: Accepted (Phase 5.2)
- Date: 2026-12-01

## Context
A recent month is ~30 GB compressed, ~211 GiB raw, ~95M games (`make sample-month`, 2026-10).
The Phase 1–4 pipeline holds a whole month at each step: downloaded file, raw chunks, then a
whole month of bronze. That peaks near 2.8× the compressed size (~82 GiB), above the PRD's
1.5× (FR-DL4) and above the free disk (backlog). Phase 5.1 added a streaming slicer that writes
the month as slices of ~100 chunks (~25 GiB raw, ~11M games) and waits for each slice to be
marked done; nothing consumed the slices yet.

## Decisions
- **One slice at a time through every per-game stage.** `spark/jobs/slice.py` takes slice k
  through bronze → delete its raw chunks → silver → annotations → `_done` → delete its bronze
  rows, in one Spark app (no 20 s fixed cost per stage). Only the month-level steps run once:
  finalize → maintenance (OPTIMIZE/Z-ORDER/VACUUM) → ch-load.
- **`slice` column** on bronze, silver, stats and quarantine (NULL for whole-month runs, added
  with `mergeSchema`). A slice write replaces `month = M AND (slice = k OR slice IS NULL)`;
  a whole-month write replaces `month = M`. Either way a game is never counted twice when a
  month switches mode. Whole-month bronze refuses a month whose manifest says `sliced`.
- **Markers make reruns safe at any step.** `_bronze` (bronze reconciled; chunks may then be
  deleted, so a rerun skips bronze) and `_done` (all results; the slicer's backpressure and
  finalize read it). `_done` is written before bronze is deleted; a rerun of a done slice only
  repeats the idempotent delete.
- **Reconciliation per slice and per month.** Per slice: `bronze:sNN`, `silver:sNN` in
  `ops.reconciliation` (DQ-03, DQ-08 and the silver contract per slice). Finalize checks the
  month: slices' source counts = month manifest, Σ bronze + bronze quarantine = source,
  silver + silver quarantine = Σ bronze, DQ-04 and DQ-08 on the month; it writes the usual
  `bronze` and `silver` stages, so ch-load (DQ-12), `recon-report` and the backfill's
  "complete" check work unchanged.
- **DQ-04 across slices** in finalize: a game_id in silver in more than one slice keeps the first
  slice's row; later copies go to quarantine (`layer = 'silver'`, `duplicate_game_id`) and
  their stats rows are removed. Quarantine first (MERGE insert-if-absent), then delete (MERGE),
  so a crash in between is repaired by a rerun.
- **Overlap download and compute:** the flow runs the slicer with `ahead = 2`, so slice k + 1
  downloads while slice k is processed (`ahead = 1` would serialise them).

- **Parallel range download** (Phase 5, after 2026-11). Lichess serves each connection at
  about 0.8 MiB/s: the 28 GiB of 2026-11 took 10 h on one stream while Spark needed ~16 min
  per slice. Measured from the laptop: 1 connection 0.8 MiB/s, 4 connections 2.8 MiB/s. The
  slicer now fetches consecutive 32 MiB ranges over 4 connections (`--connections`) and parses
  them in order; at most ~5 blocks (160 MiB) are held in memory. A failed or short range
  raises, and the slicer's restart logic resumes the slice as before. Four connections is a
  deliberate limit (polite use of a free service).
  **Update 2026-12-07: default back to 1 connection.** Against Lichess the parallel mode
  received no complete 32 MiB range in 2 minutes, while one connection (curl and the
  project's client) got 12 MB/s that day; the cause is not found (it works against a local
  server that throttles each connection). `--connections 4` stays available for slow days.

## Consequences
- Peak local disk ≈ one slice of raw chunks being written + one slice of raw chunks until its
  bronze reconciles + one slice of bronze + the month's silver so far; to be measured on a real
  month in Phase 5 (target < 1.5× compressed).
- Per-slice header drift (DQ-07) compares each slice with the previous month: a drift warning
  can repeat once per slice.
- `make month` (whole month) stays the path for 2013–2016; `make month-sliced` is the path
  for large months. Bronze of a sliced month never exists whole, so `golden-extract` and
  `profile-bronze` need a slice-aware variant if they are ever run on one.
