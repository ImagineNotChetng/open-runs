"""Gold-layer constants and path helpers for Kamal's Spark / analytics part.

The Lakehouse module exposes `config.py`, `spark_session.py` and
`silver_common.py` and they are mounted on `PYTHONPATH` by
`compose.analytics.yml`, so the Gold jobs read the Silver Hudi tables with
exactly the same Hudi/S3A settings used to write them.
"""

import os

import config as lakehouse_config

# ---------------------------------------------------------------------------
# Analytical thresholds / decisions (see analytics/README.md and md/)
# ---------------------------------------------------------------------------
# silver_builds.duration_s = updated_at - started_at is approximate. 75 runs
# exceed 24h because GitHub touches old run objects weeks later, so duration
# aggregations cap outliers at one day and also expose the median.
DURATION_CAP_SECONDS = 86_400

# A job is flagged flaky only when it has enough history and a flaky score
# above the threshold defined in the cahier des charges (score > 0.05).
FLAKY_MIN_EXECUTIONS = 20
FLAKY_SCORE_THRESHOLD = 0.05
# The score is computed over the last 30 days of job executions.
FLAKY_WINDOW_DAYS = 30

# MLlib failure-prediction target workflow (cahier des charges section 8).
ML_WORKFLOW = os.getenv("ML_WORKFLOW", "").strip()
DEFAULT_BRANCH = os.getenv("DEFAULT_BRANCH", "main")

# Job-name classification: silver_tests rows are GitHub Actions JOBS, not unit
# tests. Only test-like jobs should feed the flaky-jobs dashboard widget.
TEST_JOB_POSITIVE_REGEX = r"(?i)(test|lint|build|e2e|playwright|validate|curriculum)"
TEST_JOB_NEGATIVE_REGEX = (
    r"(?i)(push|delete|setup|report|template|triage|commits|pr title|"
    r"lock|analyze|copilot|autoclose|clients -|image|deploy)"
)


def gold_path(table: str) -> str:
    """Return the MinIO S3A path for a Gold table inside cicd-lakehouse."""
    return f"s3a://{lakehouse_config.LAKEHOUSE_BUCKET}/gold/{table}"


def silver_path(table: str) -> str:
    """Re-export the Lakehouse Silver path helper for convenience."""
    return lakehouse_config.silver_path(table)
