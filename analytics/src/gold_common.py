"""Shared helpers for the Gold Hudi jobs."""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from gold_config import gold_path, silver_path
from silver_common import build_hudi_options


def load_silver(spark: SparkSession, table: str) -> DataFrame:
    """Read a Silver Hudi table and drop Hudi metadata columns."""
    raw = spark.read.format("hudi").load(silver_path(table))
    data_cols = [c for c in raw.columns if not c.startswith("_hoodie_")]
    return raw.select(*data_cols)


def write_gold(
    spark: SparkSession,
    df: DataFrame,
    table: str,
    recordkey_field: str,
) -> int:
    """Upsert a Gold DataFrame into s3a://cicd-lakehouse/gold/<table> as Hudi COW.

    Every Gold table gets a `refreshed_at` column that is used as the Hudi
    precombine field, so re-running the pipeline updates rows in place instead
    of appending duplicates.
    """
    enriched = df.withColumn("refreshed_at", F.current_timestamp())
    options = build_hudi_options(
        table_name=table,
        recordkey_field=recordkey_field,
        precombine_field="refreshed_at",
    )
    path = gold_path(table)
    (
        enriched.write.format("hudi")
        .options(**options)
        # ML tables describe a single chronological split, even if the target changes.
        .mode("overwrite" if table.startswith("gold_ml_") else "append")
        .save(path)
    )
    total = spark.read.format("hudi").load(path).count()
    print(f"[OK] Gold Hudi table '{table}' written at {path} (total rows={total})")
    return total


def read_gold(spark: SparkSession, table: str) -> DataFrame:
    """Read a Gold Hudi table and drop Hudi metadata columns."""
    raw = spark.read.format("hudi").load(gold_path(table))
    data_cols = [c for c in raw.columns if not c.startswith("_hoodie_")]
    return raw.select(*data_cols)


def builds_with_job_durations(builds: DataFrame, tests: DataFrame) -> DataFrame:
    """Replace the approximate run duration with the span of the run's jobs.

    silver_builds.duration_s is updated_at - started_at, and GitHub touches
    updated_at long after a run ends. A finished run really lasts from the
    start of its first job to the end of its last job, which silver_tests
    records exactly. Runs without job data keep the old approximation.
    """
    spans = (
        tests.filter(F.col("started_at").isNotNull() & F.col("completed_at").isNotNull())
        .groupBy("run_id", "run_attempt")
        .agg(
            (
                F.unix_timestamp(F.max("completed_at")) - F.unix_timestamp(F.min("started_at"))
            ).alias("_job_span_s")
        )
    )
    return (
        builds.join(spans, ["run_id", "run_attempt"], "left")
        .withColumn(
            "duration_s",
            F.when(
                (F.col("status") == "completed") & (F.col("_job_span_s") >= 0),
                F.col("_job_span_s"),
            ).otherwise(F.col("duration_s")),
        )
        .drop("_job_span_s")
    )
