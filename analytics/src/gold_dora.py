"""Gold layer: DORA indicators.

Writes:
- gold_dora_deployments_daily  : successful production deployments per day
                                 with 7-day and 30-day rolling counts
- gold_dora_deployments_weekly : same, aggregated by ISO week
- gold_dora_lead_time          : per-deployment approximated lead time
- gold_dora_summary            : one row per DORA / quality KPI with an
                                 availability flag

Data caveats (from Mohamed's handover + the cahier des charges):
- Only deployments with `is_prd_environment = True AND was_successful = True`
  are counted. `latest_status = 'inactive'` does NOT mean a failure.
- `first_success_at` is the real deployment success timestamp.
- Lead time follows the cahier des charges: "time between a merge on the default branch and
  the next production deployment", matched by DATE (an approximation, as the
  CDC says). A merge is the first push build of a commit on main; a deployment
  ships every merge made since the previous successful deployment of the same
  production environment. The first deployment of each environment has no
  previous one, so its lead time is left empty.
- Change Failure Rate = failed production deployments / (failed + successful).
  A deployment failed when it reached a `failure`/`error` status and never
  succeeded.
- Time to restore = time between a failed production deployment and the next
  successful deployment of the same environment (average, in hours).
"""

import sys

from pyspark.sql import Row
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DoubleType,
    StringType,
    StructField,
    StructType,
)

from gold_common import builds_with_job_durations, load_silver, read_gold, write_gold
from gold_config import DEFAULT_BRANCH, FLAKY_SCORE_THRESHOLD, FLAKY_MIN_EXECUTIONS, DURATION_CAP_SECONDS
from spark_session import get_spark

DEPLOYMENTS_DAILY_SQL = """
WITH succ AS (
    SELECT first_success_at
    FROM silver_deployments
    WHERE is_prd_environment = true
      AND was_successful = true
      AND first_success_at IS NOT NULL
),
bounds AS (
    SELECT MIN(CAST(first_success_at AS DATE)) AS mn,
           MAX(CAST(first_success_at AS DATE)) AS mx
    FROM succ
),
spine AS (
    SELECT CAST(day AS DATE) AS deployment_date
    FROM (SELECT explode(sequence(mn, mx, interval 1 day)) AS day FROM bounds)
),
daily AS (
    SELECT CAST(first_success_at AS DATE) AS deployment_date, COUNT(*) AS deployments
    FROM succ
    GROUP BY CAST(first_success_at AS DATE)
),
joined AS (
    SELECT s.deployment_date, COALESCE(d.deployments, 0) AS deployments
    FROM spine s LEFT JOIN daily d ON s.deployment_date = d.deployment_date
)
SELECT
    deployment_date,
    deployments,
    SUM(deployments) OVER (
        ORDER BY deployment_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
    ) AS deployments_rolling_7d,
    SUM(deployments) OVER (
        ORDER BY deployment_date ROWS BETWEEN 29 PRECEDING AND CURRENT ROW
    ) AS deployments_rolling_30d
FROM joined
"""

DEPLOYMENTS_WEEKLY_SQL = """
SELECT
    CAST(date_trunc('week', first_success_at) AS DATE) AS week_start,
    COUNT(*) AS deployments
FROM silver_deployments
WHERE is_prd_environment = true
  AND was_successful = true
  AND first_success_at IS NOT NULL
GROUP BY CAST(date_trunc('week', first_success_at) AS DATE)
"""

# Merges shipped by each successful production deployment (one row per merge).
# Column names and types of gold_dora_lead_time are kept unchanged so the Hudi
# table and the PostgreSQL export keep working; ci_start_at now holds the
# first merge shipped by the deployment and matched_builds the merge count.
SHIPPED_MERGES_SQL = """
WITH succ AS (
    SELECT deployment_id, environment, sha, first_success_at,
           LAG(first_success_at) OVER (
               PARTITION BY environment ORDER BY first_success_at, deployment_id
           ) AS prev_success_at
    FROM silver_deployments
    WHERE is_prd_environment = true
      AND was_successful = true
      AND first_success_at IS NOT NULL
),
merges AS (
    SELECT head_sha AS merge_sha, MIN(created_at) AS merged_at
    FROM silver_builds
    WHERE branch = :default_branch AND event = 'push' AND created_at IS NOT NULL
    GROUP BY head_sha
)
SELECT
    s.deployment_id,
    m.merge_sha,
    m.merged_at,
    unix_timestamp(s.first_success_at) - unix_timestamp(m.merged_at) AS lead_s
FROM succ s
JOIN merges m
  ON m.merged_at > s.prev_success_at
 AND m.merged_at <= s.first_success_at
"""

LEAD_TIME_SQL = """
WITH succ AS (
    SELECT deployment_id, environment, sha, first_success_at,
           LAG(first_success_at) OVER (
               PARTITION BY environment ORDER BY first_success_at, deployment_id
           ) AS prev_success_at
    FROM silver_deployments
    WHERE is_prd_environment = true
      AND was_successful = true
      AND first_success_at IS NOT NULL
),
per_deployment AS (
    SELECT deployment_id,
           MIN(merged_at) AS first_merge_at,
           COUNT(*) AS merges,
           CAST(AVG(lead_s) AS BIGINT) AS avg_lead_s
    FROM shipped_merges
    GROUP BY deployment_id
)
SELECT
    s.deployment_id,
    s.environment,
    s.sha,
    s.first_success_at,
    p.first_merge_at AS ci_start_at,
    COALESCE(p.merges, 0) AS matched_builds,
    p.avg_lead_s AS lead_time_seconds,
    ROUND(p.avg_lead_s / 3600.0, 2) AS lead_time_hours,
    CASE
        WHEN s.prev_success_at IS NULL THEN 'first_deployment_no_window'
        WHEN p.deployment_id IS NULL THEN 'no_merge_in_window'
        ELSE 'merge_to_deploy'
    END AS lead_time_method
FROM succ s
LEFT JOIN per_deployment p ON s.deployment_id = p.deployment_id
"""

SUMMARY_SCHEMA = StructType(
    [
        StructField("metric", StringType(), False),
        StructField("value", DoubleType(), True),
        StructField("unit", StringType(), True),
        StructField("available", BooleanType(), False),
        StructField("period_start", DateType(), True),
        StructField("period_end", DateType(), True),
        StructField("notes", StringType(), True),
    ]
)


def _metric(name, value, unit, available, period_start, period_end, notes):
    return Row(
        metric=name,
        value=(float(value) if value is not None else None),
        unit=unit,
        available=available,
        period_start=period_start,
        period_end=period_end,
        notes=notes,
    )


def main() -> None:
    print("=" * 60)
    print("GOLD DORA: deployment frequency, lead time and KPI summary")
    print("=" * 60)

    spark = get_spark("gold-dora")
    spark.sparkContext.setLogLevel("WARN")

    try:
        tests = load_silver(spark, "silver_tests")
        builds = builds_with_job_durations(load_silver(spark, "silver_builds"), tests)
        deployments = load_silver(spark, "silver_deployments")
        builds.createOrReplaceTempView("silver_builds")
        deployments.createOrReplaceTempView("silver_deployments")
        builds.cache()
        deployments.cache()

        deployments_daily = spark.sql(DEPLOYMENTS_DAILY_SQL)
        deployments_weekly = spark.sql(DEPLOYMENTS_WEEKLY_SQL)
        shipped_merges = spark.sql(SHIPPED_MERGES_SQL, args={"default_branch": DEFAULT_BRANCH}).cache()
        shipped_merges.createOrReplaceTempView("shipped_merges")
        lead_time = spark.sql(LEAD_TIME_SQL)

        write_gold(spark, deployments_daily, "gold_dora_deployments_daily", "deployment_date")
        write_gold(spark, deployments_weekly, "gold_dora_deployments_weekly", "week_start")
        write_gold(spark, lead_time, "gold_dora_lead_time", "deployment_id")

        # ---- Build KPI inputs -------------------------------------------
        build_stats = builds.agg(
            F.sum(F.when(F.col("conclusion") == "success", 1).otherwise(0)).alias("successes"),
            F.sum(F.when(F.col("conclusion") == "failure", 1).otherwise(0)).alias("failures"),
            F.median(
                F.when(
                    (F.col("duration_s").isNotNull()) & (F.col("duration_s") <= DURATION_CAP_SECONDS),
                    F.col("duration_s"),
                )
            ).alias("median_duration_s"),
            F.expr(
                f"percentile_approx(CASE WHEN duration_s IS NOT NULL AND duration_s <= {DURATION_CAP_SECONDS} "
                f"THEN duration_s END, 0.9)"
            ).alias("p90_duration_s"),
        ).collect()[0]
        successes = int(build_stats["successes"] or 0)
        failures = int(build_stats["failures"] or 0)
        build_success_rate = successes / (successes + failures) if (successes + failures) else None

        # ---- Deployment frequency inputs --------------------------------
        prd_stats = deployments.agg(
            F.sum(
                F.when(
                    (F.col("is_prd_environment") == True) & (F.col("was_successful") == True),
                    1,
                ).otherwise(0)
            ).alias("successful_prd"),
            F.min(
                F.when(
                    (F.col("is_prd_environment") == True) & (F.col("was_successful") == True),
                    F.col("first_success_at"),
                )
            ).alias("first_deploy_at"),
            F.max(
                F.when(
                    (F.col("is_prd_environment") == True) & (F.col("was_successful") == True),
                    F.col("first_success_at"),
                )
            ).alias("last_deploy_at"),
        ).collect()[0]
        successful_prd = int(prd_stats["successful_prd"] or 0)
        period_start = (
            (prd_stats["first_deploy_at"].date() if prd_stats["first_deploy_at"] else None)
        )
        period_end = (prd_stats["last_deploy_at"].date() if prd_stats["last_deploy_at"] else None)
        days_span = (
            (period_end - period_start).days + 1
            if (period_start is not None and period_end is not None)
            else None
        )
        deploy_per_day = successful_prd / days_span if days_span else None
        deploy_per_week = deploy_per_day * 7 if deploy_per_day is not None else None

        # ---- Lead time inputs -------------------------------------------
        # Lead time is measured per change (merge), as DORA defines it.
        lead_stats = shipped_merges.agg(
            F.count("lead_s").alias("merges"),
            F.avg("lead_s").alias("avg_s"),
            F.expr("percentile_approx(lead_s, 0.5)").alias("median_s"),
            F.max("lead_s").alias("max_s"),
        ).collect()[0]
        shipped = int(lead_stats["merges"] or 0)
        matched = lead_time.filter(F.col("lead_time_seconds").isNotNull()).count()
        median_lead_h = (lead_stats["median_s"] / 3600.0) if lead_stats["median_s"] is not None else None
        avg_lead_h = (lead_stats["avg_s"] / 3600.0) if lead_stats["avg_s"] is not None else None

        # ---- Change failure rate and time to restore ---------------------
        prd = deployments.filter(F.col("is_prd_environment") == True)
        failed = prd.filter(
            (F.col("was_successful") == False)
            & F.exists("status_history", lambda st: st.state.isin("failure", "error"))
        ).select(
            "deployment_id",
            "environment",
            F.expr(
                "array_min(transform(filter(status_history, st -> st.state IN ('failure', 'error')), "
                "st -> st.created_at))"
            ).alias("failed_at"),
        )
        failed_prd = failed.count()
        finished_prd = failed_prd + successful_prd
        change_failure_rate = failed_prd / finished_prd if finished_prd else None

        next_success = prd.filter(F.col("was_successful") == True).select(
            F.col("environment").alias("success_env"), "first_success_at"
        )
        restores = (
            failed.join(
                next_success,
                (F.col("environment") == F.col("success_env"))
                & (F.col("first_success_at") > F.col("failed_at")),
                "left",
            )
            .groupBy("deployment_id", "failed_at")
            .agg(F.min("first_success_at").alias("restored_at"))
            .filter(F.col("restored_at").isNotNull())
        )
        restore_stats = restores.agg(
            F.count("*").alias("restored"),
            F.avg(
                (F.unix_timestamp("restored_at") - F.unix_timestamp("failed_at")) / 3600.0
            ).alias("avg_h"),
        ).collect()[0]
        restored = int(restore_stats["restored"] or 0)
        time_to_restore_h = restore_stats["avg_h"]

        # ---- Flaky jobs (computed by gold_metrics) -----------------------
        flaky_count = None
        try:
            flaky = read_gold(spark, "gold_flaky_jobs")
            flaky_count = flaky.filter(F.col("is_test_job") & F.col("is_flaky")).count()
        except Exception as exc:  # pragma: no cover - defensive for standalone runs
            print(f"[WARN] Could not read gold_flaky_jobs ({exc}); flaky count will be null")

        summary_rows = [
            _metric(
                "build_success_rate",
                build_success_rate,
                "ratio",
                True,
                period_start,
                period_end,
                f"success/(success+failure) over {successes + failures} completed builds; "
                "cancelled/action_required/startup_failure excluded",
            ),
            _metric(
                "build_median_duration_s",
                build_stats["median_duration_s"],
                "seconds",
                True,
                period_start,
                period_end,
                f"median duration_s, outliers > {DURATION_CAP_SECONDS}s excluded",
            ),
            _metric(
                "build_p90_duration_s",
                build_stats["p90_duration_s"],
                "seconds",
                True,
                period_start,
                period_end,
                f"p90 duration_s, outliers > {DURATION_CAP_SECONDS}s excluded",
            ),
            _metric(
                "deployment_frequency_per_day",
                deploy_per_day,
                "deployments/day",
                deploy_per_day is not None,
                period_start,
                period_end,
                f"{successful_prd} successful production deployments over {days_span or 0} days "
                "(is_prd_environment AND was_successful)",
            ),
            _metric(
                "deployment_frequency_per_week",
                deploy_per_week,
                "deployments/week",
                deploy_per_week is not None,
                period_start,
                period_end,
                "deployment_frequency_per_day * 7",
            ),
            _metric(
                "lead_time_median_hours",
                median_lead_h,
                "hours",
                median_lead_h is not None,
                period_start,
                period_end,
                f"APPROXIMATION by date: merge on the default branch -> next production deployment; "
                f"median over {shipped} merges shipped by {matched}/{successful_prd} deployments",
            ),
            _metric(
                "lead_time_avg_hours",
                avg_lead_h,
                "hours",
                avg_lead_h is not None,
                period_start,
                period_end,
                f"APPROXIMATION by date, average over {shipped} merges",
            ),
            _metric(
                "change_failure_rate",
                change_failure_rate,
                "ratio",
                change_failure_rate is not None,
                period_start,
                period_end,
                f"{failed_prd} failed / {finished_prd} finished production deployments "
                "(failed = failure/error status and never successful)",
            ),
            _metric(
                "time_to_restore_hours",
                time_to_restore_h,
                "hours",
                time_to_restore_h is not None,
                period_start,
                period_end,
                f"average time from a failed production deployment to the next successful "
                f"one in the same environment ({restored}/{failed_prd} failures restored)",
            ),
            _metric(
                "flaky_test_jobs",
                flaky_count,
                "jobs",
                flaky_count is not None,
                period_start,
                period_end,
                f"test-like jobs with >= {FLAKY_MIN_EXECUTIONS} executions and "
                f"flaky_score > {FLAKY_SCORE_THRESHOLD}",
            ),
        ]
        summary_df = spark.createDataFrame(summary_rows, schema=SUMMARY_SCHEMA)
        write_gold(spark, summary_df, "gold_dora_summary", "metric")

        print("\n[INFO] DORA / quality summary:")
        for row in summary_df.orderBy("metric").collect():
            value = "n/a" if row["value"] is None else f"{row['value']:.4f}"
            print(
                f"  {row['metric']}: {value} {row['unit']} "
                f"(available={row['available']})"
            )

        print("\n[INFO] Deployment frequency (weekly):")
        for row in deployments_weekly.orderBy("week_start").collect():
            print(f"  {row['week_start']}: {row['deployments']} deployments")

        builds.unpersist()
        deployments.unpersist()
        shipped_merges.unpersist()

    except Exception as exc:
        print(f"[ERROR] gold_dora job failed: {exc}")
        spark.stop()
        sys.exit(1)

    spark.stop()
    print("GOLD_DORA COMPLETED SUCCESSFULLY")
    sys.exit(0)


if __name__ == "__main__":
    main()
