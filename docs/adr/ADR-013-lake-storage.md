# ADR-013: Lake storage budget

- Status: Accepted
- Date: 2026-11-29

## Evidence
Real ceiling: the Mac's free disk (68 GiB). Docker Desktop's disk is a sparse file on it; its
452 GB "size" is only a maximum. A 2013–2016 backfill is 48 months, 20.8 GiB compressed
(`tools/plan_backfill.py`, HTTP HEAD only).

Lake per month as measured (all object versions, before 7-day VACUUM retention passed):

| Month | Source | Lake | Factor | bronze | raw | silver |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 2016-01 | 831 MiB | 7,292 MiB | 8.8x | 5,641 | 1,179 | 454 |
| 2017-04 | 3,320 MiB | 18,247 MiB | 5.5x | 10,074 | 4,836 | 2,393 |

Causes: reruns and compaction keep old versions for 7 days; raw chunks (1.42x the source)
were never deleted; snappy Parquet on movetext. `make codec-probe` on 2016-01 bronze
(Delta writes on the cluster): snappy 1,887 MiB, zstd 1,158 MiB (0.614x).

## Decisions
- zstd for every lake write (`spark.sql.parquet.compression.codec`).
- Raw chunks deleted once bronze reconciled (`make raw-cleanup`, guarded by
  `ops.reconciliation`; manifest kept). Re-running bronze then needs `make chunk`; golden
  fixtures must be extracted before the cleanup.
- bronze is never compacted (no 7-day duplicate).
- Expected steady state ~1.6x the compressed size per month (~33 GiB for 2013–2016).
