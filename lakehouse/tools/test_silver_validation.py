"""Run with submit.sh tools/test_silver_validation.py. No Kafka or MinIO writes."""

import json
import unittest

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from verify_silver import expected_rows, verify_frames


class SilverValidation(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.appName("silver-validation-tests")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def bronze(self, *records):
        return self.spark.createDataFrame(
            [(json.dumps(r), 0, i) for i, r in enumerate(records, 50)],
            "raw_json string, kafka_partition int, kafka_offset long",
        )

    def test_latest_attempt_and_changed_key_set(self):
        run = dict(
            run_id=1,
            run_attempt=1,
            status="completed",
            conclusion="success",
            started_at="2026-01-01T12:00:00Z",
            updated_at="2026-01-01T12:01:00Z",
        )
        bronze = self.bronze(
            run,
            dict(run, conclusion="failure"),
            dict(run, updated_at="2026-01-01T12:00:30Z"),
            dict(run, run_attempt=2, status="in_progress", conclusion=None),
            dict(run, run_id=2),
        )
        silver = expected_rows(bronze, "builds").cache()
        try:
            records = {(r.run_id, r.run_attempt): r for r in silver.collect()}
            self.assertEqual(set(records), {(1, 1), (1, 2), (2, 1)})
            self.assertEqual(records[1, 1].source_kafka_offset, 51)
            self.assertEqual(records[1, 1].conclusion, "failure")
            self.assertEqual(records[1, 1].duration_s, 60)
            self.assertIsNone(records[1, 2].duration_s)
            self.assertTrue(verify_frames("builds", bronze, silver))
            for label, invalid in [
                ("duplicate", silver.unionByName(silver.limit(1))),
                ("missing", silver.filter("run_id = 1")),
                ("wrong keys", silver.withColumn("run_id", F.col("run_id") + 10)),
                ("stale", silver.withColumn("conclusion", F.lit("success"))),
                (
                    "null status",
                    silver.withColumn("status", F.lit(None).cast("string")),
                ),
                ("empty", silver.limit(0)),
            ]:
                with self.subTest(label=label):
                    self.assertFalse(verify_frames("builds", bronze, invalid))
        finally:
            silver.unpersist()

    def test_job_duration_and_skipped_jobs(self):
        job = dict(
            job_id=5,
            run_id=1,
            run_attempt=1,
            status="completed",
            started_at="2026-01-01T12:00:00Z",
            completed_at="2026-01-01T12:00:05Z",
        )
        for seconds, valid in [(5, True), (9, False), (-1, False)]:
            bronze = self.bronze(
                dict(job, duration_s=seconds, conclusion="success"),
                dict(job, job_id=6, conclusion="skipped", duration_s=None),
            )
            self.assertEqual(
                verify_frames("tests", bronze, expected_rows(bronze, "tests")), valid
            )

    def test_new_environment_and_updated_history(self):
        item = dict(
            deployment_id=7,
            environment="prd-new",
            sha="a" * 40,
            created_at="2026-01-01T12:00:00Z",
            status_history=[],
        )
        status = dict(status_id=8, state="success", created_at="2026-01-01T12:01:00Z")
        bronze = self.bronze(
            item,
            dict(
                item,
                latest_status="success",
                latest_status_at=status["created_at"],
                status_history=[status],
            ),
        )
        silver = expected_rows(bronze, "deployments")
        row = silver.first()
        self.assertTrue(row.is_prd_environment and row.was_successful)
        self.assertEqual(row.first_success_at, row.event_ts)
        self.assertTrue(verify_frames("deployments", bronze, silver))
        wrong = silver.withColumn("status_history", F.slice("status_history", 1, 0))
        self.assertFalse(verify_frames("deployments", bronze, wrong))


if __name__ == "__main__":
    unittest.main(verbosity=2)
