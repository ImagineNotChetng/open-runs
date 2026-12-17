"""Read-only verification of Silver Hudi tables with a per-table check registry.

Usage:
    spark-submit tools/verify_silver.py silver_builds
    spark-submit tools/verify_silver.py silver_tests
"""

import sys
from functools import reduce
from operator import and_, or_

from silver_common import is_production, read_bronze
from config import bronze_path, silver_path
from pyspark.sql import Window
from pyspark.sql import functions as F
from schemas import SCHEMAS, TIMESTAMP_FIELDS
from silver_common import ISO_FORMAT
from spark_session import get_spark

EXPECTED_SILVER_BUILDS_SCHEMA = [
    ("run_id", "LongType"),
    ("run_attempt", "IntegerType"),
    ("workflow", "StringType"),
    ("event", "StringType"),
    ("branch", "StringType"),
    ("head_sha", "StringType"),
    ("status", "StringType"),
    ("conclusion", "StringType"),
    ("created_at", "TimestampType"),
    ("started_at", "TimestampType"),
    ("updated_at", "TimestampType"),
    ("duration_s", "LongType"),
    ("source_kafka_partition", "IntegerType"),
    ("source_kafka_offset", "LongType"),
]

EXPECTED_SILVER_TESTS_SCHEMA = [
    ("job_id", "LongType"),
    ("run_id", "LongType"),
    ("run_attempt", "IntegerType"),
    ("head_sha", "StringType"),
    ("job_name", "StringType"),
    ("status", "StringType"),
    ("conclusion", "StringType"),
    ("started_at", "TimestampType"),
    ("completed_at", "TimestampType"),
    ("duration_s", "LongType"),
    ("event_ts", "TimestampType"),
    ("source_kafka_partition", "IntegerType"),
    ("source_kafka_offset", "LongType"),
]

EXPECTED_SILVER_DEPLOYMENTS_SCHEMA = [
    ("deployment_id", "LongType"),
    ("environment", "StringType"),
    ("production_environment", "BooleanType"),
    ("ref", "StringType"),
    ("sha", "StringType"),
    ("created_at", "TimestampType"),
    ("updated_at", "TimestampType"),
    ("latest_status", "StringType"),
    ("latest_status_at", "TimestampType"),
    ("status_history", "ArrayType"),
    ("was_successful", "BooleanType"),
    ("first_success_at", "TimestampType"),
    ("is_prd_environment", "BooleanType"),
    ("event_ts", "TimestampType"),
    ("source_kafka_partition", "IntegerType"),
    ("source_kafka_offset", "LongType"),
]

EXPECTED_STATUS_HISTORY_ELEMENT_SCHEMA = [
    ("status_id", "LongType"),
    ("state", "StringType"),
    ("created_at", "TimestampType"),
]

# The schema is a contract. Counts, identities and outcomes come from this batch.
TABLES = {
    "builds": (EXPECTED_SILVER_BUILDS_SCHEMA, ["run_id", "run_attempt"], "updated_at"),
    "tests": (EXPECTED_SILVER_TESTS_SCHEMA, ["job_id"], "event_ts"),
    "deployments": (EXPECTED_SILVER_DEPLOYMENTS_SCHEMA, ["deployment_id"], "event_ts"),
}

REQUIRED = {
    "builds": ["run_id", "run_attempt", "status", "updated_at"],
    "tests": ["job_id", "run_id", "run_attempt", "status", "event_ts"],
    "deployments": [
        "deployment_id",
        "environment",
        "created_at",
        "event_ts",
        "sha",
        "status_history",
    ],
}


def expected_rows(bronze, topic):
    """Reconstruct the expected snapshot independently of the Hudi write jobs."""
    schema, keys, event_time = TABLES[topic]
    rows = bronze.select(
        F.from_json("raw_json", SCHEMAS[topic], {"mode": "FAILFAST"}).alias("data"),
        F.col("kafka_partition").alias("source_kafka_partition"),
        F.col("kafka_offset").alias("source_kafka_offset"),
    ).select("data.*", "source_kafka_partition", "source_kafka_offset")
    for name in TIMESTAMP_FIELDS[topic]:
        rows = rows.withColumn(name, F.to_timestamp(name, ISO_FORMAT))

    if topic == "builds":
        duration = F.unix_timestamp("updated_at") - F.unix_timestamp("started_at")
        rows = rows.withColumn(
            "duration_s",
            F.when((F.col("status") == "completed") & (duration >= 0), duration),
        )
    elif topic == "tests":
        rows = rows.withColumn("event_ts", F.coalesce("completed_at", "started_at"))
    else:
        history = F.transform(
            "status_history",
            lambda s: s.withField(
                "created_at", F.to_timestamp(s.created_at, ISO_FORMAT)
            ),
        )
        rows = rows.withColumn("status_history", history)
        successes = F.filter("status_history", lambda s: s.state == "success")
        rows = (
            rows.withColumn("was_successful", F.size(successes) > 0)
            .withColumn(
                "first_success_at",
                F.array_min(F.transform(successes, lambda s: s.created_at)),
            )
            .withColumn("is_prd_environment", is_production())
            .withColumn(
                "event_ts", F.coalesce("latest_status_at", "updated_at", "created_at")
            )
        )

    order = Window.partitionBy(*keys).orderBy(
        F.col(event_time).desc_nulls_last(), F.col("source_kafka_offset").desc()
    )
    return (
        rows.withColumn("_rank", F.row_number().over(order))
        .filter(F.col("_rank") == 1)
        .select(*[name for name, _ in schema])
    )


def invalid_record(topic):
    """Enforce domain rules even if the same bad value appears in both layers."""
    required = REQUIRED[topic] + ["source_kafka_partition", "source_kafka_offset"]
    invalid = reduce(or_, [F.col(name).isNull() for name in required])
    if topic == "deployments":
        first = F.col("first_success_at")
        return (
            invalid
            | ~F.col("sha").rlike(r"^[0-9a-f]{40}$")
            | (first.isNotNull() != F.col("was_successful"))
            | (first < F.col("created_at"))
            | F.exists("status_history", lambda s: s.isNull() | s.created_at.isNull())
        )

    duration = F.col("duration_s")
    invalid = invalid | (duration < 0)
    if topic == "tests":
        elapsed = F.unix_timestamp("completed_at") - F.unix_timestamp("started_at")
        invalid = invalid | (duration.isNotNull() & ~duration.eqNullSafe(elapsed))
    return invalid


def verify_frames(topic, bronze, silver):
    schema, keys, _ = TABLES[topic]
    actual = [(f.name, type(f.dataType).__name__) for f in silver.schema]
    if actual != schema:
        print(f"[FAIL] {topic} schema: {actual}, expected {schema}")
        return False
    if topic == "deployments":
        element = silver.schema["status_history"].dataType.elementType
        nested = [
            (f.name, type(f.dataType).__name__) for f in getattr(element, "fields", [])
        ]
        if nested != EXPECTED_STATUS_HISTORY_ELEMENT_SCHEMA:
            print(f"[FAIL] status_history schema: {nested}")
            return False

    stats = silver.agg(
        F.count("*").alias("rows"),
        F.countDistinct(*keys).alias("keys"),
        F.count(F.when(invalid_record(topic), 1)).alias("invalid"),
    ).first()
    if not stats.rows:
        # Empty Silver is correct when Bronze had nothing for this topic yet (e.g.
        # deployments on a fresh platform, before the collector sends any). It is
        # an error only if Bronze already held records long before this check:
        # Silver was built during this DAG run, so it must have seen them.
        old = bronze.filter(
            F.col("ingested_at") < F.current_timestamp() - F.expr("INTERVAL 30 MINUTES")
        ).count()
        if old:
            print(f"[FAIL] {topic}: Silver is empty but Bronze has {old} older records")
            return False
        print(f"[PASS] {topic}: empty, as expected (no Bronze records before this run)")
        return True
    if stats.rows != stats.keys or stats.invalid:
        print(f"[FAIL] {topic}: duplicate/null keys or invalid records: {stats}")
        return False

    # bronze-stream keeps appending while the DAG runs, so compare Silver only
    # with the Bronze records that existed when Silver was built: every Kafka
    # offset up to the highest offset Silver has seen, per partition. Newer
    # records are checked by the next run; older ones are still fully verified.
    watermark = silver.groupBy("source_kafka_partition").agg(
        F.max("source_kafka_offset").alias("_max_offset")
    )
    bronze = (
        bronze.join(
            F.broadcast(watermark),
            bronze["kafka_partition"] == watermark["source_kafka_partition"],
        )
        .filter(F.col("kafka_offset") <= F.col("_max_offset"))
        .drop("source_kafka_partition", "_max_offset")
    )

    # Presence markers distinguish absent rows from nullable values. A full join
    # catches equal-sized tables containing different keys as well as stale values.
    expected = (
        expected_rows(bronze, topic).withColumn("_expected", F.lit(True)).alias("b")
    )
    observed = silver.withColumn("_observed", F.lit(True)).alias("s")
    same_values = reduce(
        and_,
        [
            F.col(f"b.{name}").eqNullSafe(F.col(f"s.{name}"))
            for name, _ in schema
            if name not in keys
        ],
    )
    diff = (
        expected.join(observed, keys, "full")
        .agg(
            F.count(F.when(F.col("_observed").isNull(), 1)).alias("missing"),
            F.count(F.when(F.col("_expected").isNull(), 1)).alias("extra"),
            F.count(
                F.when(F.col("_expected") & F.col("_observed") & ~same_values, 1)
            ).alias("changed"),
        )
        .first()
    )
    if any(diff):
        print(f"[FAIL] {topic} differs from latest Bronze records: {diff}")
        return False
    print(f"[PASS] {topic}: {stats.rows} unique rows match latest Bronze records")
    return True


def verify_table(spark, topic):
    raw = spark.read.format("hudi").load(silver_path("silver_" + topic))
    silver = raw.select(
        *[c for c in raw.columns if not c.startswith("_hoodie_")]
    ).cache()
    try:
        bronze = read_bronze(spark, bronze_path(topic))
        if not verify_frames(topic, bronze, silver):
            return False
        if topic == "tests":
            builds = spark.read.format("hudi").load(silver_path("silver_builds"))
            orphans = silver.join(
                builds, ["run_id", "run_attempt"], "left_anti"
            ).count()
            if orphans:
                print(f"[FAIL] {orphans} jobs without a matching build attempt")
                return False
        return True
    finally:
        silver.unpersist()


TABLE_VERIFIERS = {"silver_" + topic: topic for topic in TABLES}


def main() -> None:
    if len(sys.argv) < 2:
        print(
            f"Usage: verify_silver.py <table_name> (available: {list(TABLE_VERIFIERS.keys())})"
        )
        sys.exit(2)

    targets = sys.argv[1:]
    for t in targets:
        if t not in TABLE_VERIFIERS:
            print(
                f"[ERROR] Unknown Silver table '{t}'. Available: {list(TABLE_VERIFIERS.keys())}"
            )
            sys.exit(2)

    print("=" * 60)
    print(f"LAKEHOUSE SILVER VERIFICATION: {targets}")
    print("=" * 60)

    spark = get_spark("lakehouse-verify-silver")
    spark.sparkContext.setLogLevel("WARN")

    all_ok = True
    try:
        for t in targets:
            if not verify_table(spark, TABLE_VERIFIERS[t]):
                all_ok = False
    finally:
        spark.stop()

    print("\n" + "=" * 60)
    if all_ok:
        print("ALL SILVER VERIFICATION CHECKS PASSED")
        sys.exit(0)
    else:
        print("SILVER VERIFICATION FAILED")
        sys.exit(1)


if __name__ == "__main__":
    main()
