# Benchmarks

Results are stored in `ops.benchmark_results` (ClickHouse) and exported to
`docs/results/benchmark_results.csv`. Stage timings come from the pipeline's own
`ops.pipeline_runs` rows. Run with `make bench MONTHS="..."` (BM-1) and `make bench-cores` (BM-4).

## BM-1 baseline (Phase 1)

Laptop: Docker VM 11.7 GB, Spark standalone 2 workers × 2 cores, executor 2 GiB,
chunk target 256 MiB, nothing else running on Docker.

| Month | Stage | Games | Raw MiB | Seconds | Games/s | Raw MiB/s |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 2013-01 | chunk | 121,332 | 89 | 0.5 | 250,686 | 182.9 |
| 2013-01 | bronze | 121,332 | 89 | 22.2 | 5,472 | 4.0 |
| 2013-01 | month (chunk + bronze) | 121,332 | 89 | 22.7 | 5,355 | 3.9 |
| 2016-01 | chunk | 4,770,357 | 4,351 | 20.6 | 231,458 | 211.1 |
| 2016-01 | bronze | 4,770,357 | 4,351 | 127.5 | 37,402 | 34.1 |
| 2016-01 | month (chunk + bronze) | 4,770,357 | 4,351 | 148.2 | 32,199 | 29.4 |

Download is network-bound and excluded from processing time (2016-01: 47 s and 254 s on
two days for the same file).

**Reading the numbers.** From the two months, bronze costs ≈ 20 s fixed per run (Spark
startup, manifest, reconciliation reads) plus ≈ 44,000 games/s marginal. Small months are
dominated by the fixed part; that is the first Phase 5 lever.

## BM-4 cores per worker (Phase 5)

`make bench-cores`: the first 10 chunks of 2026-10 (about 1.3M games, 2.8 GiB of raw PGN,
one slice) processed from scratch at each setting. 2 workers, one executor per worker,
executor memory 2 GiB at every setting. Seconds are the slice job's bronze, silver and
annotations steps.

| Cores per worker (Spark total) | Bronze s | Silver s | Annotations s | Slice s | Games/s | Raw MiB/s | Speedup |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2 (4) | 78 | 66 | 56 | 200 | 6,522 | 14.4 | 1.00× |
| **3 (6)** | **52** | **49** | **30** | **130** | **9,995** | **22.1** | **1.53×** |
| 4 (8) | 54 | 53 | 39 | 146 | 8,881 | 19.7 | 1.36× |
| 3 (6), no write sort | 48 | 48 | 35 | 130 | 9,983 | 22.1 | 1.53× |

**Decision: 3 cores per worker** (`SPARK_WORKER_CORES=3`, `spark.executor.cores 3`), the new
default. From 2 to 3 cores the gain matches the extra cores (1.53× for 1.5×), with bronze, the CPU-bound
parse, scaling fully. 4 cores is slower than 3 on every step. It is not yet explained. The likely
causes are the 2 GiB executor shared by 4 tasks (less memory per task, more GC) and 8 Spark
threads competing with SeaweedFS and the driver in the Docker VM. One run per setting, so
differences of a few seconds are within noise; the 2 → 3 gain is not.

**Spill.** The run recorded about 8 GiB of spill at every setting, but that figure counts it three
times: bronze, silver and annotations of a slice run in one Spark app, and each job recorded the
app's running totals. The real figure is about 2.7 GiB per run, close to the sample's 2.8 GiB of
raw PGN. It came from the partitioned Delta writes: Spark sorts every row by the partition
column before writing, though a slice holds a single month. With
`spark.sql.maxConcurrentOutputFileWriters 2` the writer keeps a file open per partition
instead of sorting. Locally, 300k synthetic games went from 424 MiB of spill to none, with the same rows
and the same number of files. Each job now records only its own stages.
On the laptop (last row of the table) spill went from ~2.7 GiB to 0 and the time stayed at 130 s:
the sort was not what limited speed. What it saves is temporary disk, which a full month
measures (`make measure` now samples disk growth; Phase 5 gate).

## 2026-11 end to end (first gate run)

`make measure M=2026-11`: 95,146,393 games, 28 GiB compressed, 8 slices, 3 cores per worker,
no write sort. Peak disk growth 39.4 GiB on the laptop (about 1.4× the compressed file; gate
< 1.5×), no manual cleanup. 624 minutes, of which the download was 600: Lichess served the
single stream at ~0.75 MiB/s. Spark per slice of ~13M games: bronze 5.4 min, silver 6.1,
annotations 4.6 (16 min; 29 min for 2026-10 at 2 cores with the write sort). Finalize 2.2 min,
maintenance 6, ClickHouse load 2.4. One executor OOM-killed (fixed in the memory budget,
ADR-002); a parallel download option was added (ADR-017).

## 2026-09 end to end (Phase 5 gate run, memory budget)

`make measure M=2026-09` from a fresh `make demo`: 89,616,462 games, 27.2 GiB compressed,
7 slices, 3 cores per worker, executor heap 1792m with two malloc arenas. Exit 0 in 223.9 min
(3.7 h). Every slice and the month reconciled exactly (144 games quarantined, all
`elo_out_of_range`); ClickHouse equal to silver for games, clock and eval stats.

| | 2026-11 (before) | 2026-09 (memory budget) |
| --- | --- | --- |
| OOM kills | 1 | **0** |
| Lowest memory available in the VM | 43 MiB | **827 MiB** |
| Peak disk growth / compressed file | ~1.4× | **1.3×** (35.3 GiB) |
| Spark per ~13M-game slice | 16 min | 16.5 min (bronze 5.8, silver 6.0, annotations 4.7) |

Finalize 1.8 min, maintenance 5.8, ClickHouse load 2.3. Spark ran about 2 h of the 3.7; the
rest the flow waited for the next slice to download.

## Targets (PRD section 3, set at the end of Phase 1)

| Metric | Baseline | Target |
| --- | --- | --- |
| Batch throughput (bronze, 2016-01) | 37,400 games/s | ≥ 75,000 games/s by Phase 5 (2×) |
| Month processing time (2016-01, download complete → bronze) | 148 s | report per stage as silver/gold land |
| Month processing time (recent ~95M-game month) | extrapolated ≈ 50 min | measured in Phase 5 |
| Peak disk | 1.09× (2016-01) | < 1.5× compressed |
| Row-count reconciliation | exact (2013-01, 2016-01) | exact, every month |

The recent-month figure was a linear extrapolation (chunker at ~210 MiB/s over ~200 GB raw,
bronze at the marginal rate). Measured in Phase 5 (2026-09, above): 3.7 h for 89.6M games, of
which ~2 h Spark from raw PGN to clock and eval stats and the rest waiting on the download;
peak disk 1.3×; every month reconciled exactly.
