# ADR-014: Data lifecycle: local data is a rebuildable cache

- Status: Accepted
- Date: 2026-11-29

## Context
After the 2013–2016 backfill the lake held 53.7 GiB of live objects: bronze 43.3 GiB (raw
movetext incl. old versions within the 7-day retention), silver 8.7 GiB, stats 1.3 GiB. Docker
used 162 GB of the Mac's disk for all projects. The owner does not want project data sitting
on the laptop between work sessions.

## Decisions
- **Source of truth is Lichess** (CC0, re-downloadable). Everything local can be rebuilt with
  `make backfill` (2013–2016 took ~4 h 20 min).
- **Bronze is temporary.** `make bronze-retire` deletes a month's bronze only if `ops` shows
  its silver reconciled and its latest silver and annotations runs succeeded; it runs in
  `make month` / `process-month` after annotations. VACUUM on bronze uses 0-hour retention so
  space is released now (single writer, no concurrent readers, no need for bronze time travel).
  Manifests and `ops` records stay, so lineage and reconciliation history remain.
- **Kept:** silver, annotation stats (7-day retention, normal VACUUM), ClickHouse.
- **Reclaim:** `make lake-compact` (SeaweedFS `volume.vacuum`, > 20% garbage); Docker Desktop
  returns freed blocks of its sparse disk image to macOS.
- **`make destroy`** removes this project's containers, volumes, images and `data/` after typing
  `lichess`. Rebuild: `make up-all` and a backfill.

## Consequences
- Re-running silver or annotations for a retired month needs download → chunk → bronze again.
- `make golden-extract` and `make profile-bronze` work only before a month is retired.
