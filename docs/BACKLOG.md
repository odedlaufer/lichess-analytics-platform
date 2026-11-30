# Backlog (final phase)

- **Project start script**: stop every container of other local projects (by
  `com.docker.compose.project` label, all profiles) and start only this project's services.
- **Frontend** for the analytics.
- **Presentation** of the project.

## Before Phase 5 (recent ~95M-game months)
- **Memory budget overcommits the Docker VM.** The 2013–2016 backfill had 3 global OOM kills of
  executor JVMs (~2.6–2.9 GB RSS each, kernel log); Spark recovered by re-running the work.
  Measured peak: SeaweedFS ≤ 2 GB + ClickHouse ~1 GB + Prefect + 2 workers ~3.3 GB each +
  driver slightly exceeds the 11.7 GB VM. Re-budget (executor memory, worker limits, services
  running during batch) before larger months.
- **Disk.** 31 GiB free after the backfill (lake 58.8 GiB on disk incl. old versions awaiting
  the 7-day VACUUM and the old 32 GB volume). Three recent months (~30 GB compressed each) do
  not fit as is; needs a plan (one month at a time, what is kept, or more space).

## Final phase: showing the project (after Phase 6)
- **One command to run it** for a recruiter: stop other projects' containers, start only this
  one, open the dashboards (extends the start-script item above).
- **Frontend**: a small page with the key visualizations, if Superset alone does not show it well.
- **Deployed website**: a public URL with the results (static charts and headline numbers; the
  full stack does not run in the cloud for free).
- **Demo**: a short guided walkthrough or recording.
- **Presentation.**
