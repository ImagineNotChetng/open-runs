# Analytics Module — Gold Hudi Tables, DORA Metrics & MLlib

## 1. Overview & Architecture

This folder (`analytics/`, owned by **Kamal**) implements the **Gold analytics** layer on top of the Silver Hudi tables produced by the Lakehouse module:

1. **Spark SQL Gold tables** in Apache Hudi (`COPY_ON_WRITE`, unpartitioned) for build success, duration, workflow summary and flaky jobs.
2. **The 4 DORA indicators** (deployment frequency, lead time, change failure rate, time to restore) derived from `silver_deployments` and `silver_builds`.
3. **MLlib build-failure prediction** for the busiest eligible workflow or the one named by `ML_WORKFLOW` (Logistic Regression + Random Forest).

```text
+-----------------------------------------------------------------------------------+
|                   Silver Hudi tables (Lakehouse module, Mohamed)                  |
|      silver_builds       |       silver_tests      |      silver_deployments      |
+------------------------------+----------------------------------------------------+
                               |
                               | Spark batch read (format("hudi")) via s3a://
                               v
+-----------------------------------------------------------------------------------+
|                Gold Hudi tables: s3a://cicd-lakehouse/gold/<table>                |
|                                                                                   |
|  gold_metrics.py                                                                  |
|   - gold_build_success_daily                                                      |
|   - gold_build_workflow_summary                                                   |
|   - gold_build_duration_daily                                                     |
|   - gold_flaky_jobs                                                               |
|  gold_dora.py                                                                     |
|   - gold_dora_deployments_daily                                                   |
|   - gold_dora_deployments_weekly                                                  |
|   - gold_dora_lead_time                                                           |
|   - gold_dora_summary                                                             |
|  ml_failure.py                                                                    |
|   - gold_ml_failure_metrics                                                       |
|   - gold_ml_failure_predictions                                                   |
+------------------------------+----------------------------------------------------+
                               |
                               v
                    Airflow orchestration (Youssef) / Grafana dashboard
```

### Directory Layout

```text
analytics/
├── .gitattributes          # LF line endings for *.sh (Linux containers)
├── Dockerfile              # Spark 3.5.1 + numpy/pandas required by PySpark MLlib
├── README.md               # This file
├── compose.analytics.yml   # One-shot Spark container, reuses ingestion_default + lakehouse Ivy cache
├── submit.sh               # Central spark-submit wrapper (Hudi 0.15.0 / Spark 3.5.1 / hadoop-aws 3.3.4)
├── run_all.sh              # Full Gold pipeline + verification
├── src/
│   ├── gold_config.py      # Paths, thresholds, test-job classifier regexes
│   ├── gold_common.py      # Silver loader, Gold Hudi upsert writer, Gold reader
│   ├── gold_metrics.py     # Success rate, duration, flaky jobs
│   ├── gold_dora.py        # DORA deployment frequency / lead time / summary
│   └── ml_failure.py       # MLlib failure prediction for the selected workflow
└── tools/
    ├── inspect_silver.py   # Read-only Silver inventory (profiling helper)
    └── verify_gold.py      # Asserts Gold row counts, keys, distributions, ML metrics
```

---

## 2. Prerequisites

- **Kafka + Lakehouse already executed**: the 3 Silver Hudi tables must exist in MinIO (`s3a://cicd-lakehouse/silver/...`).
- **MinIO running** (`lakehouse-minio`, S3 API on the Docker network at `http://minio:9000`).
- **Docker network `ingestion_default`** must exist (created by `ingestion/compose.kafka.yml`).
- **Ivy cache volume** `lakehouse_lakehouse_ivy_cache` must exist (created by a Lakehouse Spark run). It is mounted as an external volume to avoid re-downloading JARs.
- **First build**: the analytics image extends `apache/spark:3.5.1-scala2.12-java17-python3-ubuntu` with `numpy` and `pandas` (PySpark MLlib imports them). Because the service uses `profiles: ["tools"]`, build with the profile enabled.

---

## 3. Quick Start (from repository root)

```powershell
# 0. One-time (or after Dockerfile changes): build the analytics image
docker compose -f analytics/compose.analytics.yml --profile tools build

# 1. Make sure Silver exists (Lakehouse pipeline, if not already run)
docker compose -f lakehouse/compose.lakehouse.yml up -d minio
docker compose -f lakehouse/compose.lakehouse.yml run --rm --entrypoint bash spark /opt/lakehouse/run_all.sh

# 2. Run the entire analytics pipeline + verification (~10 minutes on a laptop)
docker compose -f analytics/compose.analytics.yml run --rm --entrypoint bash analytics /opt/analytics/run_all.sh
```

Expected final output:

```text
ANALYTICS PIPELINE SUMMARY
  - gold_metrics               : PASS
  - gold_dora                  : PASS
  - ml_failure                 : PASS
  - verify_gold                : PASS
ALL GOLD VERIFICATION CHECKS PASSED
```

---

## 4. Command Reference

All commands run from the repository root. The one-shot `analytics` service is removed after exit (`--rm`).

| Action | Command | Result |
| :--- | :--- | :--- |
| **Build image (first time)** | `docker compose -f analytics/compose.analytics.yml --profile tools build` | Builds `cicd-analytics-spark:local` |
| **Full pipeline + verify** | `docker compose -f analytics/compose.analytics.yml run --rm --entrypoint bash analytics /opt/analytics/run_all.sh` | Runs 3 jobs then `verify_gold` |
| **Pipeline without verification** | `... /opt/analytics/run_all.sh --skip-verify` | Runs `gold_metrics`, `gold_dora`, `ml_failure` |
| **Single step** | `... /opt/analytics/run_all.sh --only <step>` | `gold_metrics`, `gold_dora`, `ml_failure`, `verify_gold` |
| **Build metrics Gold only** | `docker compose -f analytics/compose.analytics.yml run --rm analytics src/gold_metrics.py` | Writes 4 Gold tables |
| **DORA Gold only** | `docker compose -f analytics/compose.analytics.yml run --rm analytics src/gold_dora.py` | Writes 4 DORA tables |
| **ML only** | `docker compose -f analytics/compose.analytics.yml run --rm analytics src/ml_failure.py` | Writes metrics + predictions |
| **Verify Gold** | `docker compose -f analytics/compose.analytics.yml run --rm analytics tools/verify_gold.py` | Read-only assertions, exit code 0/1 |
| **Inspect Silver** | `docker compose -f analytics/compose.analytics.yml run --rm analytics tools/inspect_silver.py` | Prints Silver counts/distributions |

Every step is idempotent: Gold Hudi tables are written with `upsert` on a stable record key, so re-running produces the same current state.

---

## 5. Gold Tables & Metrics

All tables are written with `write_gold()` in `src/gold_common.py`:
- Path: `s3a://cicd-lakehouse/gold/<table_name>`
- Hudi `COPY_ON_WRITE`, `hoodie.metadata.enable=false`, `NonpartitionedKeyGenerator`
- Extra column `refreshed_at` (timestamp) used as Hudi `precombine` field, so the latest run wins.

### 5.1 `gold_build_success_daily`

| Column | Type | Notes |
| :--- | :--- | :--- |
| `run_date` | Date | `to_date(coalesce(started_at, created_at))` (record key part 1) |
| `workflow` | String | Workflow name (record key part 2) |
| `total_runs` | Long | All Silver build rows for that day/workflow |
| `successes` | Long | `conclusion = 'success'` |
| `failures` | Long | `conclusion = 'failure'` |
| `total_completed` | Long | successes + failures |
| `excluded_runs` | Long | cancelled / action_required / startup_failure |
| `success_rate` | Double | `successes / total_completed` |
| `refreshed_at` | Timestamp | Write timestamp (precombine) |

Read with `spark.read.format("hudi").load("s3a://cicd-lakehouse/gold/gold_build_success_daily")`.

### 5.2 `gold_build_workflow_summary`

One row per `workflow` (record key), with `total_runs`, `successes`, `failures`, `excluded_runs`, `success_rate`, `failure_rate`, `median_duration_s`, `p90_duration_s`, `avg_duration_s`, `duration_outlier_count`, `first_run_at`, `last_run_at`.

`verify_gold.py` checks that the success and failure totals equal those of `silver_builds`. Durations follow the rule in section 6.1.

### 5.3 `gold_build_duration_daily`

`run_date` + `workflow` (composite record key), `sampled_runs`, `median_duration_s`, `p90_duration_s`, `p95_duration_s`, `avg_duration_s`, `duration_outlier_count`.

### 5.4 `gold_flaky_jobs`

One row per distinct `job_name` seen in Silver. The counts and the score cover the **last 30 days** (up to the most recent job in the data); a job that did not run in that window keeps its row with zeros, so Gold never keeps a stale score.

| Column | Notes |
| :--- | :--- |
| `job_name` | Record key |
| `total_executions` | Job rows in the 30-day window (any conclusion) |
| `executions_considered` | Only `success` / `failure` in the window |
| `successes`, `failures` | Counts among considered |
| `skipped`, `cancelled` | Other conclusions in the window |
| `distinct_commits` | Distinct `head_sha` in the window |
| `mixed_commits` | Commits where the job failed **then** succeeded |
| `flaky_failures` | Failures **followed by a later success** of the same job on the same commit |
| `failure_rate` | `failures / executions_considered` |
| `flaky_score` | `flaky_failures / executions_considered` |
| `is_flaky` | `executions_considered >= 20 AND flaky_score > 0.05` |
| `first_seen_at`, `last_seen_at` | Job time bounds over the whole history |
| `is_test_job` | Regex classifier applied in `gold_metrics.py` |

### 5.5 DORA tables

Successful production deployment = `is_prd_environment = true AND was_successful = true`, dated by `first_success_at`.

- **`gold_dora_deployments_daily`**: `deployment_date` (record key), `deployments`, 7-day and 30-day rolling counts.
- **`gold_dora_deployments_weekly`**: `week_start` (record key), `deployments`.
- **`gold_dora_lead_time`**: one row per successful production deployment, keyed by `deployment_id`.
  - Each deployment ships the merges on `main` made since the **previous successful deployment of the same environment** (a merge = first `push` build of a commit on `main`).
  - `ci_start_at` = first merge shipped, `matched_builds` = number of merges shipped, `lead_time_seconds` / `lead_time_hours` = average merge → deployment time.
  - `lead_time_method`: `merge_to_deploy`, `no_merge_in_window`, or `first_deployment_no_window` (the first deployment of an environment has no previous one, so it stays empty).
- **`gold_dora_summary`** (long format): `metric`, `value`, `unit`, `available`, `period_start`, `period_end`, `notes`. Metrics: `build_success_rate`, `build_median_duration_s`, `build_p90_duration_s`, `deployment_frequency_per_day`, `deployment_frequency_per_week`, `lead_time_median_hours`, `lead_time_avg_hours`, `change_failure_rate`, `time_to_restore_hours`, `flaky_test_jobs`. A metric is `available = false` only when there is no data to compute it (for example no failed deployment yet for the time to restore); `notes` explains how each value was computed.

### 5.6 ML tables

- **`gold_ml_failure_metrics`** (2 rows, key `model_name`): `workflow`, `train_rows`, `test_rows`, `auc`, `accuracy`, `precision`, `recall`, `f1`, `positive_rate_test`, `baseline_accuracy`, `threshold`, `feature_list`, `trained_at`.
- **`gold_ml_failure_predictions`** (key `model_name,run_id,run_attempt`): held-out test predictions for both models, with `event`, `branch`, `run_date`, `actual_failure`, `predicted_failure`, `failure_probability`, `split`.

---

## 6. Modeling & Metric Decisions

### 6.1 Build success and duration

- Success/failure only for `conclusion IN ('success', 'failure')`; cancelled/action_required/startup_failure are excluded from rates, as required by the cahier des charges.
- **Run duration = from the start of its first job to the end of its last job** (`builds_with_job_durations()` in `gold_common.py`, from `silver_tests`). `silver_builds.duration_s` (`updated_at - started_at`) is only a fallback for runs without job data, because GitHub touches `updated_at` long after a run ends.
- Runs above **86,400 s (24 h)** are excluded from averages and percentiles and counted in `duration_outlier_count`. The **average** (`avg_duration_s`) is the value required by the cahier des charges; median and p90 are also stored.

### 6.2 Flaky jobs

- A job is **flaky** when it **failed and then succeeded on the same commit (`head_sha`)**: a retry that passed without a code change (cahier des charges, section 8). A success followed by a failure is a real new failure, not instability.
- `flaky_score = flaky_failures / executions_considered`, computed over the **last 30 days**; job flagged when `executions_considered >= 20` and `flaky_score > 0.05`.
- `is_test_job` lets the dashboard separate test-like jobs from other jobs (for example `Check PR Template`). The dashboard shows the ranked list, so unstable jobs below the threshold are visible too.

### 6.3 DORA

- **Deployment frequency**: successful production deployments, grouped by `first_success_at`. Never use `latest_status = 'success'` (most old deployments become `inactive` when replaced) or `production_environment` (always `false` in this repository).
- **Lead time**: cahier des charges definition, *time between a merge on main and the next production deployment*, matched **by date** as the cahier des charges allows (commit timestamps are not collected). The summary reports the median and the average **per merge**.
- **Change failure rate** = failed production deployments / (failed + successful). A deployment failed when it reached a `failure` or `error` status and never succeeded.
- **Time to restore** = average time between a failed production deployment (its first `failure`/`error` status) and the next successful deployment of the same environment.

### 6.4 ML failure prediction

- Reference workflow: `CI - Node.js`, runs with `conclusion IN ('success', 'failure')`.
- Features: `event_is_pr`, `branch_is_main`, `hour_of_day`, `day_of_week`, `prev_label`, `failure_rate_last_10`.
- Chronological split: oldest **80%** for training, newest **20%** for the test.
- Example result on the November snapshot (positive class = failure; the current values are in Grafana):

| Model | AUC | Accuracy | Precision | Recall | F1 |
| :--- | ---: | ---: | ---: | ---: | ---: |
| Logistic Regression | 0.6964 | 0.7328 | 0.5405 | 0.2000 | 0.2920 |
| Random Forest | **0.7039** | 0.7328 | 0.5385 | 0.2100 | 0.3022 |

On that snapshot the baseline majority-class accuracy is 0.7245 and Random Forest meets the target **AUC >= 0.70**; recall is low because failures are a minority of the test set (~27.6%).

---

## 7. What `verify_gold.py` Proves

All checks compare Gold with the Silver tables it was built from, so they hold on any data (snapshot or live):

- `gold_build_workflow_summary` success/failure totals equal `silver_builds`, with one row per workflow.
- Daily tables are populated and their composite keys are unique.
- `gold_flaky_jobs` has one row per Silver job name with unique keys, and `is_flaky` follows the `>=20` / `>0.05` rule. The number of flagged jobs is reported, not required (a quiet month can have none).
- DORA daily/weekly sums equal the successful production deployments in Silver; lead time has one row per deployment, a value exactly for deployments that shipped merges, and no negative value.
- The summary contains all required metrics; the change failure rate is a ratio in `[0, 1]` and the time to restore is not negative.
- Both ML models have valid AUC in `[0, 1]`, predictions are populated and keyed uniquely, and the best AUC is compared against 0.70.
- All 10 Gold tables exist.

Exit code is `0` only if every check passes.

---

## 8. Design Decisions

1. **Gold Hudi upsert with `NonpartitionedKeyGenerator`** — composite keys (`run_date,workflow`, `model_name,run_id,run_attempt`) work with Hudi 0.15 without partitioning; the dataset is tiny, so `COPY_ON_WRITE` keeps reads fast.
2. **`refreshed_at` precombine** — Gold rows get a write timestamp. ML outputs replace the previous split on each training run. Other tables use upserts.
3. **Reuse the Lakehouse Ivy cache** — `analytics/compose.analytics.yml` mounts the external volume `lakehouse_lakehouse_ivy_cache` at `/tmp/ivy`, so JARs are downloaded once.
4. **Local analytics Dockerfile** — `numpy==1.26.4` and `pandas==2.2.3` are installed because the upstream Spark image does not include them and PySpark MLlib imports them. `numpy<2` is pinned for compatibility with PySpark 3.5.
5. **`run_all.sh` with `--only`** — mirrors the Lakehouse runner so each step can become an independent Airflow task with a non-zero exit code on failure.

---

## 9. Known Limitations

1. **Lead time is an approximation by date** (as the cahier des charges states): a merge is assigned to the next deployment of each environment, without knowing exactly which commits a deployment contained.
2. **Few failed deployments**: the change failure rate and the time to restore rely on a small number of events; they become more meaningful as live data accumulates.
3. **Run duration needs the jobs**: runs whose jobs were not collected fall back to `updated_at - started_at`.
4. **ML recall is low** (~0.20) despite AUC ≥ 0.70; precision/recall can be tuned by lowering the decision threshold, but the pipeline stores the default 0.5 threshold and `failure_probability` so dashboards can re-threshold.
5. **Weekly deployment frequency uses observed weeks** (including partial first and last weeks); it is not normalized to a full quarter.

---

## 10. Handover for Youssef (Airflow / Grafana)

- **One command for the full analytics stage**:
  ```bash
  docker compose -f analytics/compose.analytics.yml run --rm --entrypoint bash analytics /opt/analytics/run_all.sh
  ```
- **Per-task commands** (`BashOperator`, non-zero exit on failure):
  ```bash
  docker compose -f analytics/compose.analytics.yml run --rm --entrypoint bash analytics /opt/analytics/run_all.sh --only gold_metrics
  docker compose -f analytics/compose.analytics.yml run --rm --entrypoint bash analytics /opt/analytics/run_all.sh --only gold_dora
  docker compose -f analytics/compose.analytics.yml run --rm --entrypoint bash analytics /opt/analytics/run_all.sh --only ml_failure
  docker compose -f analytics/compose.analytics.yml run --rm --entrypoint bash analytics /opt/analytics/run_all.sh --only verify_gold
  ```
- **Read the Gold tables** with `spark.read.format("hudi").load("s3a://cicd-lakehouse/gold/<table>")`.
- **Dashboard entry points**: `gold_build_success_daily`, `gold_build_workflow_summary`, `gold_build_duration_daily`, `gold_flaky_jobs`, `gold_dora_summary`, `gold_dora_deployments_weekly`, `gold_ml_failure_metrics`.

---

## 11. Troubleshooting

| Symptom | Cause | Fix |
| :--- | :--- | :--- |
| `ModuleNotFoundError: No module named 'numpy'` / `'pandas'` | Image built before the analytics Dockerfile existed, or MLlib requirements missing | `docker compose -f analytics/compose.analytics.yml --profile tools build` |
| `No services to build` | The `analytics` service uses `profiles: ["tools"]` | Add `--profile tools` to `docker compose build` |
| `network ingestion_default declared as external, but could not be found` | Kafka stack not started | `docker compose -f ingestion/compose.kafka.yml up -d kafka` |
| Volume `lakehouse_lakehouse_ivy_cache` not found | Lakehouse Spark never ran | Run the Lakehouse pipeline once, or remove the external volume mount |
| Ivy re-download on every run | The Ivy volume is not mounted or was deleted | Check `docker volume ls` for `lakehouse_lakehouse_ivy_cache`; re-run to repopulate |
| `Timeout waiting to lock ...` / Spark container OOM | Too little Docker RAM | Keep `mem_limit: 2g`, `--driver-memory 1g`, `local[2]` (already configured) |
| `Permission denied` on `submit.sh` / `run_all.sh` | CRLF line endings | `analytics/.gitattributes` enforces LF; re-checkout the scripts |
