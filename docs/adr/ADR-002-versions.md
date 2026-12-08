# ADR-002: Version matrix

- Status: Accepted (Phase 0 complete, 2026-11-23). Changes go through a new PR updating this table.
- Date: 2026-11-19

Images are pinned by tag **and** digest in `docker-compose.yml`. Python packages are pinned by `uv.lock`.

| Component | Version | Pin | Added in |
| --- | --- | --- | --- |
| Python | 3.12 | `.python-version` | 0.1 |
| SeaweedFS | 4.54 | `chrislusf/seaweedfs:4.54@sha256:4b42c212…1222d15` | 0.2 |
| Spark | 4.1.1 (Scala 2.13) | `spark:4.1.1-scala2.13-java17-python3-ubuntu@sha256:6383b289…dca0b1ad` | 0.3 |
| Java | 17.0.19 | from Spark base image | 0.3 |
| Hadoop (client) | 3.4.2 | from Spark base image | 0.3 |
| hadoop-aws | 3.4.2 | must equal Hadoop client version; `spark/Dockerfile` | 0.3 |
| AWS SDK v2 bundle | 2.29.52 | Hadoop 3.4.2's `aws-java-sdk-v2.version`; `spark/Dockerfile` | 0.3 |
| Delta Lake | 4.4.0 (`delta-spark_4.1_2.13`) | supports Spark 4.0.1 / 4.1.0 / 4.2.0; `spark/Dockerfile` | 0.3 |
| Python in Spark image | 3.12 (deadsnakes) | matches repo; driver and executors must match | 0.3 |
| PySpark (dev, typing/tests) | 4.1.1 | `pyproject.toml`, equals cluster version | 0.3 |
| Spark job Python packages | pandera 0.35.0, pandas 2.3.3, pyarrow 21.0.0 (+ deps) | `spark/requirements.txt`, hash-locked, venv `/opt/pyenv` | 2.2 |

Why Spark 4.1.1 and not 4.2: Delta 4.4.0 supports 4.2.0, but the official Spark image is published up to 4.1.1.

## Laptop memory budget (Docker ≈ 9.7 GB)
| Service | Limit |
| --- | --- |
| seaweedfs | 2 GB (`GOMEMLIMIT=1536MiB`; was 1 GB, OOM-killed, see ADR-006) |
| spark-master | 768 MB |
| spark-history | 768 MB |
| spark-worker × 2 | 3.5 GB each (2.5 GB executor pool + 512 MB daemon + Python workers); executor heap 1792m with `MALLOC_ARENA_MAX=2` since 2026-11 (see below) |
| spark-submit (driver, on demand) | 2 GB |
| clickhouse | 3 GB |
| kafka | 1 GB (heap 512 MB) |
| postgres | 512 MB |
| prefect-server | 1 GB |
| superset | 1.5 GB |

The limits add up to more than the Docker VM (11.7 GB); what counts is the sum of what runs at
the same time. Processing 2026-11 (`make measure`), during a slice: workers 3.44 + 3.41 GB,
driver 1.26, SeaweedFS 1.17, ClickHouse 0.74, history 0.33, master, Prefect, Postgres ≈ 10.9 GB,
43 MiB left; one executor JVM (3.0 GB RSS for a 2 GB heap) was OOM-killed and Spark re-ran its
work. Since then: executor heap 1792m and two glibc malloc arenas per executor
(`spark-defaults.conf`), and `make month-sliced` stops the Spark History Server during the run
(`make history` starts it). Confirmed on a full month, 2026-09 (`make measure`, 3.7 h): 0 OOM
kills, at least 827 MiB available throughout, sum of container peaks 12.6 GB (not at the same
moment).
| Kafka (KRaft) | 4.4.0 | `apache/kafka:4.4.0@sha256:833b867a…9f777e0f` | 0.5 |
| confluent-kafka (Python) | ≥ 2.6 (locked in `uv.lock`) | `pyproject.toml` | 0.5 |
| ClickHouse | 26.8.40.7 (26.8 LTS) | `clickhouse/clickhouse-server:26.8.40.7@sha256:6d462904…2330d59` | 0.4 |
| Postgres | 18.7 | `postgres:18.7@sha256:e754b839…62a16fd61` (19 GA was 2026-11-19, too new) | 0.6 |
| Prefect | 3.9.3 | `prefecthq/prefect:3.9.3-python3.12@sha256:1f32e854…6450a30`; client `prefect==3.9.3` (must match) | 0.7 |
| Superset | 6.1.0 | `apache/superset:6.1.0@sha256:16b50bbe…19ed7f88` (tag rebuilt weekly upstream) + `psycopg2-binary==2.9.13`, `clickhouse-connect==1.12.0`; `superset/Dockerfile` | 0.8 |
