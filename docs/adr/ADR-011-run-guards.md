# ADR-011: Guards against silent, endless or doomed runs

- Status: Accepted
- Date: 2026-11-27

## Context
Three runs were lost to conditions nothing reported: another Compose project took the Docker
VM's memory twice (global OOM kills of executors, endless retries), a laptop sleep froze a
job, and a quadratic expression ran 255 minutes with a quiet terminal.

## Decisions
- **Preflight** (`make preflight`, prerequisite of every Spark job target): fails in seconds,
  printing the fix, if another Compose project is running, the Docker VM has less than
  `PREFLIGHT_MIN_AVAILABLE_MIB` (default 5000) available, or the Spark master does not have
  both workers ALIVE with no cores in use and no running application.
  Small projects can be allowed with `PREFLIGHT_ALLOW_PROJECTS` (e.g. one using ~275 MiB);
  the memory check still applies, since memory is the actual constraint.
  It also refuses when the host disk holding `DATA_DIR` has less than
  `PREFLIGHT_MIN_FREE_DISK_GIB` (default 15) free: the Mac's disk backs Docker's sparse disk
  image, so it is the real storage limit (ADR-013).
- **Heartbeat**: every job prints a `PROGRESS` line each minute (elapsed, active stages,
  tasks done of total). A quiet terminal always means something is wrong.
- **Watchdog**: every job has `--timeout-min` (default 90, `make … TIMEOUT_MIN=`). Past it,
  the driver cancels its Spark jobs and exits with `stopped by watchdog`, recorded as a failed
  run in `ops.pipeline_runs`.
- Long runs are started under `caffeinate -i` with the lid open.
