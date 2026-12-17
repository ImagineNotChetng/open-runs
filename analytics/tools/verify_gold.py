"""Read-only verification of the Gold Hudi tables produced by the analytics jobs.

The expected values are recomputed from the Silver tables with the same rules as
the Gold jobs, so the checks stay valid when live collection adds new runs,
jobs or deployments (no fixed snapshot counts).

Usage:
    spark-submit tools/verify_gold.py
"""

import sys

from pyspark.sql import functions as F

from gold_common import load_silver, read_gold
from spark_session import get_spark

EXPECTED_TABLES = [
    "gold_build_success_daily",
    "gold_build_workflow_summary",
    "gold_build_duration_daily",
    "gold_flaky_jobs",
    "gold_dora_deployments_daily",
    "gold_dora_deployments_weekly",
    "gold_dora_lead_time",
    "gold_dora_summary",
    "gold_ml_failure_metrics",
    "gold_ml_failure_predictions",
]

REQUIRED_SUMMARY_METRICS = {
    "build_success_rate",
    "deployment_frequency_per_day",
    "deployment_frequency_per_week",
    "lead_time_median_hours",
    "change_failure_rate",
    "time_to_restore_hours",
    "flaky_test_jobs",
}


def check(condition: bool, label: str, detail: str = "") -> bool:
    status = "PASS" if condition else "FAIL"
    print(f"[{status}] {label}{(' -> ' + detail) if detail else ''}")
    return condition


def main() -> None:
    spark = get_spark("analytics-verify-gold")
    spark.sparkContext.setLogLevel("WARN")
    ok = True

    try:
        # ---- Expected values, recomputed from Silver ------------------------
        builds = load_silver(spark, "silver_builds")
        tests = load_silver(spark, "silver_tests")
        deployments = load_silver(spark, "silver_deployments")

        expected_success = builds.filter(F.col("conclusion") == "success").count()
        expected_failure = builds.filter(F.col("conclusion") == "failure").count()
        expected_workflows = builds.select("workflow").distinct().count()
        expected_job_names = tests.select("job_name").distinct().count()
        expected_prod = deployments.filter(
            F.col("is_prd_environment") & F.col("was_successful")
        ).count()
        print(
            f"       Silver reference: success={expected_success}, failure={expected_failure}, "
            f"workflows={expected_workflows}, job_names={expected_job_names}, "
            f"successful_prod_deployments={expected_prod}"
        )

        # ---- Build success -------------------------------------------------
        summary = read_gold(spark, "gold_build_workflow_summary")
        total_success = summary.agg(F.sum("successes")).first()[0] or 0
        total_failure = summary.agg(F.sum("failures")).first()[0] or 0
        total_completed = total_success + total_failure
        ok &= check(
            total_success == expected_success and total_failure == expected_failure,
            "gold_build_workflow_summary success/failure totals match Silver",
            f"success={total_success}/{expected_success}, failure={total_failure}/{expected_failure}, "
            f"rate={(total_success / total_completed) if total_completed else 0:.4f}",
        )
        ok &= check(
            summary.count() == expected_workflows
            and summary.select("workflow").distinct().count() == summary.count(),
            "gold_build_workflow_summary has one row per Silver workflow",
            f"rows={summary.count()}, silver_workflows={expected_workflows}",
        )

        daily = read_gold(spark, "gold_build_success_daily")
        ok &= check(daily.count() > 0, "gold_build_success_daily is populated", f"rows={daily.count()}")
        ok &= check(
            daily.select("run_date", "workflow").distinct().count() == daily.count(),
            "gold_build_success_daily keys (run_date, workflow) are unique",
        )

        duration = read_gold(spark, "gold_build_duration_daily")
        ok &= check(
            duration.count() > 0, "gold_build_duration_daily is populated", f"rows={duration.count()}"
        )

        # ---- Flaky jobs ----------------------------------------------------
        flaky = read_gold(spark, "gold_flaky_jobs")
        ok &= check(
            flaky.count() == expected_job_names,
            "gold_flaky_jobs covers every distinct Silver job name",
            f"rows={flaky.count()}, silver_job_names={expected_job_names}",
        )
        ok &= check(
            flaky.select("job_name").distinct().count() == flaky.count(),
            "gold_flaky_jobs keys (job_name) are unique",
        )
        flagged = flaky.filter(F.col("is_flaky"))
        # A correct run can flag no job (e.g. a quiet 30-day window): report only.
        check(
            True,
            "gold_flaky_jobs flagged jobs (last 30 days)",
            f"flaky_jobs={flagged.count()} (test-like={flagged.filter('is_test_job').count()})",
        )
        ok &= check(
            flaky.filter(
                (F.col("executions_considered") >= 20) & (F.col("flaky_score") > 0.05)
            ).count()
            == flagged.count(),
            "gold_flaky_jobs is_flaky follows the >=20 executions / >0.05 score rule",
        )
        print("       Top test-like jobs by flaky score:")
        for row in (
            flaky.filter(F.col("is_test_job"))
            .orderBy(F.desc("flaky_score"), F.desc("mixed_commits"))
            .limit(5)
            .collect()
        ):
            print(
                f"       {row['job_name']!r}: score={row['flaky_score']}, "
                f"executions={row['executions_considered']}, mixed_commits={row['mixed_commits']}, "
                f"is_flaky={row['is_flaky']}"
            )

        # ---- DORA ----------------------------------------------------------
        dep_daily = read_gold(spark, "gold_dora_deployments_daily")
        dep_weekly = read_gold(spark, "gold_dora_deployments_weekly")
        lead = read_gold(spark, "gold_dora_lead_time")
        daily_sum = dep_daily.agg(F.sum("deployments")).first()[0] or 0
        weekly_sum = dep_weekly.agg(F.sum("deployments")).first()[0] or 0
        ok &= check(
            daily_sum == expected_prod,
            "gold_dora_deployments_daily sums to the successful prod deployments in Silver",
            f"sum={daily_sum}, silver={expected_prod}",
        )
        ok &= check(
            weekly_sum == expected_prod,
            "gold_dora_deployments_weekly sums to the successful prod deployments in Silver",
            f"sum={weekly_sum}, silver={expected_prod}",
        )
        ok &= check(
            lead.count() == expected_prod,
            "gold_dora_lead_time has one row per successful prod deployment",
            f"rows={lead.count()}, silver={expected_prod}",
        )
        matched = lead.filter(F.col("lead_time_seconds").isNotNull()).count()
        merge_rows = lead.filter(F.col("lead_time_method") == "merge_to_deploy").count()
        ok &= check(
            matched == merge_rows,
            "gold_dora_lead_time has a lead time exactly for deployments that shipped merges",
            f"{matched}/{expected_prod} deployments shipped at least one merge",
        )
        ok &= check(
            lead.filter(F.col("lead_time_seconds") < 0).count() == 0,
            "gold_dora_lead_time has no negative lead times",
        )

        dora_summary = read_gold(spark, "gold_dora_summary")
        metrics = {r["metric"] for r in dora_summary.select("metric").collect()}
        missing = REQUIRED_SUMMARY_METRICS - metrics
        ok &= check(not missing, "gold_dora_summary contains all required metrics", f"missing={sorted(missing)}")
        cfr = dora_summary.filter(F.col("metric") == "change_failure_rate").first()
        mttr = dora_summary.filter(F.col("metric") == "time_to_restore_hours").first()
        ok &= check(
            cfr is not None
            and cfr["available"] == (cfr["value"] is not None)
            and (cfr["value"] is None or 0.0 <= cfr["value"] <= 1.0)
            and (cfr["value"] is not None or expected_prod == 0),
            "change_failure_rate is a valid ratio",
            f"value={cfr['value'] if cfr else None}",
        )
        ok &= check(
            mttr is not None
            and mttr["available"] == (mttr["value"] is not None)
            and (mttr["value"] is None or mttr["value"] >= 0.0),
            "time_to_restore_hours is valid (empty only when no failure was restored)",
            f"value={mttr['value'] if mttr else None}",
        )

        # ---- ML ------------------------------------------------------------
        metrics_df = read_gold(spark, "gold_ml_failure_metrics")
        ok &= check(
            metrics_df.count() in (0, 2),
            "gold_ml_failure_metrics has both models or training was skipped",
            f"rows={metrics_df.count()}",
        )
        for row in metrics_df.orderBy("model_name").collect():
            ok &= check(
                row["auc"] is not None and 0.0 <= row["auc"] <= 1.0,
                f"{row['model_name']} AUC is valid",
                f"AUC={row['auc']:.4f}, accuracy={row['accuracy']:.4f}, "
                f"precision={row['precision']:.4f}, recall={row['recall']:.4f}",
            )
        best_auc = metrics_df.agg(F.max("auc")).first()[0]
        if best_auc is not None and best_auc >= 0.70:
            print(f"[PASS] Best model AUC {best_auc:.4f} meets the target >= 0.70")
        else:
            print(f"[WARN] Best model AUC {best_auc} is below the target 0.70")

        predictions = read_gold(spark, "gold_ml_failure_predictions")
        ok &= check(
            predictions.isEmpty() == metrics_df.isEmpty(),
            "ML metrics and predictions agree on training availability",
            f"rows={predictions.count()}",
        )
        ok &= check(
            predictions.select("model_name", "run_id", "run_attempt").distinct().count()
            == predictions.count(),
            "gold_ml_failure_predictions keys are unique",
        )

        # ---- Table presence ------------------------------------------------
        # The deployment tables are legitimately empty until the first successful
        # production deployment has been collected (e.g. on a fresh platform).
        deployment_tables = {
            "gold_dora_deployments_daily",
            "gold_dora_deployments_weekly",
            "gold_dora_lead_time",
        }
        for table in EXPECTED_TABLES:
            rows = read_gold(spark, table).count()
            if table in deployment_tables and expected_prod == 0:
                ok &= check(rows == 0, f"{table} is empty (no production deployment yet)", f"rows={rows}")
            elif table != "gold_flaky_jobs" and not table.startswith("gold_ml_"):
                ok &= check(rows > 0, f"{table} exists and is non-empty", f"rows={rows}")

    finally:
        spark.stop()

    print("\n" + "=" * 60)
    if ok:
        print("ALL GOLD VERIFICATION CHECKS PASSED")
        sys.exit(0)
    print("GOLD VERIFICATION FAILED")
    sys.exit(1)


if __name__ == "__main__":
    main()
