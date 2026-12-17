# Orchestration Module — Airflow, PostgreSQL export, one-command platform

This folder (`orchestration/`, owned by **Youssef**) runs the data platform automatically
and makes the Gold results readable by Grafana. It covers **EF-10** of the cahier des charges
(daily DAG + weekly ML retraining) and the **Gold → PostgreSQL** export that EF-11/EF-12 rely on.

| What | Where |
|---|---|
| Airflow DAGs | `dags/cicd_daily_pipeline.py`, `dags/cicd_weekly_ml_retrain.py`, `dags/cicd_common.py` |
| Gold → PostgreSQL export job | `jobs/export_gold_to_postgres.py` |
| Image run by every Airflow task | `pipeline.Dockerfile` |
| Services (PostgreSQL, Airflow, Grafana, docker-proxy) | `compose.orchestration.yml` |
| Whole platform in one command | `../docker-compose.yml` (repository root) |
| PostgreSQL init (databases, users) | `../dashboard/postgres/init/01-init.sql` |

---

## 1. Architecture

```text
                 Airflow scheduler (LocalExecutor, metadata in PostgreSQL "airflow")
                               |
                               | Docker API, limited by docker-proxy (containers + images only)
                               v
        one short-lived container per task, image cicd-pipeline-spark:local
        (Spark 3.5.1 + numpy/pandas + all JARs + code of lakehouse/, analytics/, orchestration/jobs/)
                               |
   Bronze (read only) --> Silver --> Gold (MinIO) --> PostgreSQL "cicd_gold" --> Grafana
```

**Design choices**

- **Continuous Bronze ingestion** runs independently in the root Compose service `bronze-stream`.
  The daily DAG checks for committed Spark batches before Silver reads the Parquet files.
- **Airflow does not run Spark itself.** Each Spark task is a `DockerOperator` that starts one container,
  runs one step (`run_all.sh --only <step>` from the lakehouse and analytics modules), streams its
  logs into Airflow and is removed. Airflow stays light (no Java, no Spark) and each step runs
  exactly as its owner tested it.
- **The code and the JARs are inside the pipeline image** (`pipeline.Dockerfile`). No bind mount is
  needed (bind mounts from a container started by Airflow do not work reliably on Docker Desktop for
  Windows), and the ~400 MB of Maven JARs (Hudi, Kafka, S3A/AWS SDK, PostgreSQL JDBC) are downloaded
  **once at build time**. Tasks start in seconds and the platform works **without internet**.
- **`docker-proxy`** (`tecnativa/docker-socket-proxy`) gives Airflow access to the Docker API for
  containers and images only, instead of mounting the full Docker socket (which would give root
  control of the host).
- **PostgreSQL between Gold and Grafana**: Grafana cannot read Hudi files, so the export job copies
  the Gold tables into PostgreSQL. Grafana connects with a **read-only** user.

## 2. The DAGs

### `cicd_daily_pipeline` — every day at 02:00 UTC

```text
check_bronze  --> silver_tests --> silver_builds --+
              --> silver_deployments -------------+--> verify_silver --> gold_metrics --> gold_dora --> check_ml_model
                                                                                                         |
                                                    +--(ML tables missing)--> ml_bootstrap --+
                                                    +--(ML tables exist)---------------------+--> verify_gold --> export_postgres
```

| Task | What it does | Owner of the code |
|---|---|---|
| `check_bronze` | Require a committed builds batch and report missing job or deployment batches | Badr / Youssef |
| `silver_tests`, `silver_builds`, `silver_deployments` | Bronze → Silver Hudi tables (upserts, deduplication). Tests run before builds: the collector sends a run before its jobs, so the later builds snapshot covers every job | Mohamed |
| `verify_silver` | Silver compared with the Bronze records it was built from (records arriving during the run are checked at the next run; empty topics are accepted) | Mohamed |
| `gold_metrics` | Success rate, durations, flaky jobs (Gold Hudi tables) | Kamal |
| `gold_dora` | DORA indicators | Kamal |
| `check_ml_model` | Branch: does `gold/gold_ml_failure_metrics` exist in MinIO? | Youssef |
| `ml_bootstrap` | First run only: trains the MLlib model (normally done by the weekly DAG) | Kamal |
| `verify_gold` | Gold compared with Silver on the 10 tables (`trigger_rule=none_failed_min_one_success`) | Kamal |
| `export_postgres` | Gold + `ci_runs` → PostgreSQL `cicd_gold` | Youssef |

Settings: `catchup=False` (no replay of missed days), `max_active_runs=1`, `max_active_tasks=1`
(one 2 GB Spark container at a time on a 16 GB laptop), `retries=1` with a 5-minute delay.

### `cicd_weekly_ml_retrain` — every Monday at 04:00 UTC

`ml_failure` (Logistic Regression + Random Forest) → `verify_gold` → `export_postgres`

## 3. Gold → PostgreSQL export (`jobs/export_gold_to_postgres.py`)

- Reads the **10 Gold Hudi tables** with the analytics helpers (`read_gold`) and writes them to
  PostgreSQL over JDBC with the same names.
- Adds **`ci_runs`** (one row per run, from `silver_builds`: workflow, branch, conclusion,
  started_at…). The alert uses individual run timestamps across all workflows and branches.
- **Idempotent**: `mode("overwrite")` + `truncate=true` empties and refills each table but keeps it,
  so the read-only grants of Grafana are preserved and re-running gives the same result.
- **Self-checking**: after each table it counts the rows in PostgreSQL and compares them with the
  source. Any mismatch or empty `ci_runs` table → exit code 1 → the Airflow task fails (red).

The 3 deployment tables (`gold_dora_deployments_daily`, `gold_dora_deployments_weekly`,
`gold_dora_lead_time`) may be empty until the first production deployment is collected; every
other table must contain rows unless jobs are absent or ML training was skipped.

Expected output (the row counts depend on the data collected so far):

```text
[OK] gold_build_success_daily         source=   ... postgres=   ...
[OK] gold_build_workflow_summary      source=   ... postgres=   ...
...
[OK] ci_runs                          source=   ... postgres=   ...
[DONE] 11 tables exported to jdbc:postgresql://postgres:5432/cicd_gold
```

## 4. PostgreSQL: databases and users

Created once by `dashboard/postgres/init/01-init.sql` (passwords read from `.env` with `\getenv`):

| Database | Owner | Used by |
|---|---|---|
| `airflow` | `airflow` | Airflow metadata (DAG runs, task states) |
| `cicd_gold` | `gold_writer` | Export job (writes) |
| — | `grafana_reader` | Grafana: `SELECT` only on `cicd_gold` (default privileges) |

Least privilege: the dashboard connection cannot modify any data.

## 5. Configuration (`.env`)

| Variable | Used by |
|---|---|
| `POSTGRES_PASSWORD` | PostgreSQL superuser |
| `AIRFLOW_DB_PASSWORD`, `GOLD_DB_PASSWORD`, `GRAFANA_DB_PASSWORD` | The 3 PostgreSQL users |
| `AIRFLOW_ADMIN_USER`, `AIRFLOW_ADMIN_PASSWORD` | Airflow UI login |
| `AIRFLOW_SECRET_KEY` | Airflow webserver (generate: `python -c "import secrets; print(secrets.token_hex(32))"`) |
| `GRAFANA_ADMIN_USER`, `GRAFANA_ADMIN_PASSWORD` | Grafana UI login |
| `POSTGRES_HOST_PORT` | Host port of PostgreSQL (default 5432) |

Missing passwords stop Docker Compose with an explicit message (`${VAR:?...}`). Passwords are passed
to task containers with `private_environment`, so they never appear in the Airflow UI.

## 6. How to run

**Whole platform** (from the repository root, see the root README):

```powershell
docker compose up -d
```

**Airflow UI**: http://localhost:8081 → unpause and trigger `cicd_daily_pipeline`.
On a fresh platform the run takes ~15–20 min (`ml_bootstrap` runs once); afterwards ~10–15 min.

**Run the export alone** (debugging, without Airflow):

```powershell
docker compose --env-file .env -f orchestration/compose.orchestration.yml run --rm gold-exporter
```

**After changing code** in `lakehouse/`, `analytics/` or `orchestration/jobs/`, rebuild the image
that Airflow runs (the code is copied inside it):

```powershell
docker compose build pipeline-image
docker compose up -d
```

DAG files (`orchestration/dags/`) are mounted into Airflow: changes are picked up in ~30 s without
rebuilding.

## 7. Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| Task fails with `No such image: cicd-pipeline-spark:local` | Pipeline image not built | `docker compose build pipeline-image` |
| Task log shows `downloading https://repo1.maven.org/...` and the task takes > 20 min | Old image without the JARs | Rebuild the image (needs internet once), check with `docker run --rm --entrypoint ls cicd-pipeline-spark:local /tmp/ivy/jars` |
| `409 Conflict ... container is running` after ~20 min | The docker-proxy connection was cut during a very long task | Same as above: tasks must be short; remove the orphan with `docker rm -f <id>` |
| `verify_gold` fails on a fresh platform | ML tables not created yet | Handled by `check_ml_model` → `ml_bootstrap` |
| `check_bronze` fails right after `docker compose up` | `bronze-stream` has not committed its first batch yet (Spark is starting) | The task retries after 5 min; or wait 1–2 min and trigger again |
| Failed task container left behind | `auto_remove="success"` keeps failed containers for inspection | `docker logs <id>`, then `docker rm <id>` |

## 8. Known limitations

- **Grafana is refreshed by the daily DAG**: Bronze receives data within seconds, but Silver, Gold and
  PostgreSQL only change when `cicd_daily_pipeline` runs (02:00 UTC, or when triggered by hand).
  A shorter schedule (for example hourly) is a one-line change in the DAG.
- **Single machine**: `LocalExecutor` and one Spark container at a time, sized for a 16 GB laptop.
