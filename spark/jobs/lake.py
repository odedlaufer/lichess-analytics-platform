"""Lake layout and helpers shared by Spark jobs."""

import json
import urllib.request
from dataclasses import dataclass
from typing import Any

from pyspark.sql import Column, SparkSession
from pyspark.sql import functions as F

DEFAULT_LAKE_ROOT = "s3a://lake"


def table_path(root: str, layer: str, name: str) -> str:
    return f"{root}/{layer}/{name}"


def read_text(spark: SparkSession, path: str) -> str:
    """Read a small file through the Hadoop FS API.

    Spark's file sources skip names starting with ``_`` (e.g. ``_manifest.json``).
    """
    jvm = spark._jvm
    assert jvm is not None
    hpath = jvm.org.apache.hadoop.fs.Path(path)
    fs = hpath.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    stream = fs.open(hpath)
    try:
        return str(jvm.org.apache.commons.io.IOUtils.toString(stream, "UTF-8"))
    finally:
        stream.close()


@dataclass(frozen=True)
class Scope:
    """What a job reads and replaces: a whole month, or one slice of a sliced month (Phase 5).

    Rows carry a `slice` column (NULL for whole-month runs). A whole-month write replaces the
    month, slices included; a slice write replaces that slice and any whole-month rows left
    from an earlier unsliced run, so switching modes never double-counts a game.
    """

    month: str
    slice: int | None = None

    def __post_init__(self) -> None:
        if self.slice is not None and not 0 <= self.slice < 1000:
            raise ValueError(f"slice out of range: {self.slice}")

    @property
    def label(self) -> str:
        return self.month if self.slice is None else f"{self.month}/s{self.slice:02d}"

    def stage(self, name: str) -> str:
        """ops.reconciliation stage: month-level 'bronze', per slice 'bronze:s03'."""
        return name if self.slice is None else f"{name}:s{self.slice:02d}"

    def replace_where(self, prefix: str = "") -> str:
        cond = f"{prefix}month = '{self.month}'"
        if self.slice is not None:
            cond += f" AND (slice = {self.slice} OR slice IS NULL)"
        return cond

    def rows(self) -> Column:
        """Filter for reading back this scope's rows."""
        cond = F.col("month") == self.month
        if self.slice is not None:
            cond = cond & (F.col("slice") == self.slice)
        return cond

    def slice_col(self) -> Column:
        return F.lit(self.slice).cast("int").alias("slice")


def ensure_slice_column(spark: SparkSession, path: str, scope: Scope) -> None:
    """Before a slice write: add the nullable `slice` column to a table written before Phase 5.

    A slice write's replaceWhere names `slice`, and Delta resolves it against the table's
    current schema before `mergeSchema` could add the column, so the column must exist first.
    Existing rows read NULL (= written by a whole-month run). No-op for whole-month writes,
    for tables that already have it, and when the table does not exist yet.
    """
    if scope.slice is None:
        return
    from pyspark.errors import AnalysisException

    try:
        columns = spark.read.format("delta").load(path).columns
    except AnalysisException:  # no table yet: the write creates it with the column
        return
    if "slice" not in columns:
        spark.sql(f"ALTER TABLE delta.`{path}` ADD COLUMNS (slice INT)")


def vacuum_now(spark: SparkSession, path: str) -> None:
    """VACUUM with 0-hour retention, for tables that need no time travel: bronze (a cache)
    and quarantine (rewritten per month/slice; its old versions only hold rejects)."""
    spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    try:
        spark.sql(f"VACUUM delta.`{path}` RETAIN 0 HOURS")
    finally:
        spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "true")


def slice_prefix(root: str, month: str, k: int) -> str:
    return f"{root}/raw/{month}/slice-{k:02d}/"


def _fs(spark: SparkSession, path: str) -> tuple[Any, Any]:
    jvm = spark._jvm
    assert jvm is not None
    hpath = jvm.org.apache.hadoop.fs.Path(path)
    return hpath.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()), hpath


def path_exists(spark: SparkSession, path: str) -> bool:
    fs, hpath = _fs(spark, path)
    return bool(fs.exists(hpath))


def write_json(spark: SparkSession, path: str, obj: dict[str, Any]) -> None:
    fs, hpath = _fs(spark, path)
    out = fs.create(hpath, True)
    try:
        out.write(bytearray(json.dumps(obj, default=str).encode("utf-8")))
    finally:
        out.close()


def delete_path(spark: SparkSession, path: str) -> bool:
    fs, hpath = _fs(spark, path)
    return bool(fs.delete(hpath, False))


def read_json(spark: SparkSession, path: str) -> dict[str, Any] | None:
    if not path_exists(spark, path):
        return None
    out: dict[str, Any] = json.loads(read_text(spark, path))
    return out


def read_manifest(spark: SparkSession, root: str, month: str) -> dict[str, Any]:
    manifest: dict[str, Any] = json.loads(read_text(spark, f"{root}/raw/{month}/_manifest.json"))
    if manifest.get("month") != month:
        raise ValueError(f"manifest month {manifest.get('month')!r} != {month!r}")
    return manifest


def read_slice_manifest(spark: SparkSession, root: str, month: str, k: int) -> dict[str, Any]:
    """The slicer's manifest for slice k: its chunks and game count (ingest/slicer.py)."""
    m = read_json(spark, slice_prefix(root, month, k) + "_manifest.json")
    if m is None:
        raise FileNotFoundError(f"{month} slice {k}: no slice manifest (not sliced yet?)")
    if m.get("slice") != k:
        raise ValueError(f"slice manifest says slice {m.get('slice')!r}, expected {k}")
    return {"month": month, "games_total": m["games"], **m}


_REPORTED: dict[str, dict[str, int]] = {}


def stage_metrics(spark: SparkSession) -> dict[str, int]:
    """Shuffle and spill bytes of this app's stages since the previous call in the same app.

    A slice runs bronze, silver and annotations in one app: each job gets only its own stages
    (the app's running totals were recorded three times before). Spark REST API on the driver.
    """
    sc = spark.sparkContext
    if not sc.uiWebUrl:
        return {}
    url = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}/stages"
    try:
        with urllib.request.urlopen(url, timeout=10) as resp:
            stages = json.loads(resp.read())
    except OSError:
        return {}
    totals = {
        "shuffle_read_bytes": sum(s.get("shuffleReadBytes", 0) for s in stages),
        "shuffle_write_bytes": sum(s.get("shuffleWriteBytes", 0) for s in stages),
        "spill_bytes": sum(
            s.get("memoryBytesSpilled", 0) + s.get("diskBytesSpilled", 0) for s in stages
        ),
    }
    before = _REPORTED.get(sc.applicationId, {})
    _REPORTED[sc.applicationId] = totals
    return {k: max(0, v - before.get(k, 0)) for k, v in totals.items()}
