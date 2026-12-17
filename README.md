**English** · [Français](docs/README.fr.md) · [العربية](docs/README.ar.md) · [Español](docs/README.es.md) · [简体中文](docs/README.zh-CN.md)

<h1 align="center"><img src="docs/assets/banner.svg" width="100%" alt="Open Runs"></h1>

<p align="center" dir="ltr">
  <a href="https://github.com/b4d5hub/open-runs/actions/workflows/collector.yml"><img src="https://github.com/b4d5hub/open-runs/actions/workflows/collector.yml/badge.svg?branch=main" height="28" alt="Collector CI"></a>
  <a href="LICENSE"><img src="docs/assets/badges/license.svg" alt="MIT"></a>
  <a href="ingestion/README.md"><img src="docs/assets/badges/python.svg" alt="Python 3.10+"></a>
  <a href="ingestion/compose.kafka.yml"><img src="docs/assets/badges/kafka.svg" alt="Kafka"></a>
  <a href="analytics/README.md"><img src="docs/assets/badges/spark.svg" alt="Spark"></a>
  <a href="orchestration/README.md"><img src="docs/assets/badges/airflow.svg" alt="Airflow"></a>
  <a href="dashboard/README.md"><img src="docs/assets/badges/grafana.svg" alt="Grafana"></a>
  <a href="docker-compose.yml"><img src="docs/assets/badges/docker.svg" alt="Docker"></a>
</p>

**GitHub Actions analytics**

Track the reliability of GitHub Actions workflows for one GitHub.com repository at a time. Compare success rates and durations, investigate jobs that fail and pass on the same commit, and explore deployment frequency and build failure predictions in Grafana.

The default example is [freeCodeCamp/freeCodeCamp](https://github.com/freeCodeCamp/freeCodeCamp). To analyze another project, set its owner and repository name in `.env`. The project needs accessible Actions runs in the collection window. GitHub Deployments are optional.

## Quick start

Use Docker with Compose v2 and Linux containers. On Windows, we recommend a 16 GB machine with at least 8 GB available to Docker Desktop through WSL2. Run the commands from the repository root.

### 1. Choose a repository

Copy `.env.example` to `.env` once. Keep an existing configuration if you have one.

```powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
```

On Linux or macOS, run `cp -n .env.example .env`. For example, to analyze [pallets/flask](https://github.com/pallets/flask), edit these lines in `.env`:

```dotenv
GITHUB_OWNER=pallets
GITHUB_REPO=flask
DEFAULT_BRANCH=main
```

Set `GITHUB_TOKEN` to a token with read access to Actions and Deployments for the selected repository. For private projects, make sure the token can access that repository. Replace the sample passwords and set a random `AIRFLOW_SECRET_KEY` before startup. You can generate a key with `python -c "import secrets; print(secrets.token_hex(32))"`. Keep `.env` private.

| Optional setting | Default | Effect |
| --- | --- | --- |
| `BACKFILL_MONTHS` | `2` | Calendar months of history on the first live scan |
| `POLL_INTERVAL_SECONDS` | `300` | Time between live scans |
| `DEFAULT_BRANCH` | `main` | Branch used for the model's default-branch feature. All branches are collected. |
| `ML_WORKFLOW` | blank | Train on the workflow with the most success/failure runs, or enter an exact workflow name |
| `PRODUCTION_ENVIRONMENTS` | `production,prod` | Additional case-insensitive names. GitHub's production flag and the `prd-` prefix also count. |

### 2. Start collection

```sh
docker compose config --quiet
docker compose up -d --build
docker compose ps -a
docker compose logs -f github-collector
```

The initial build downloads the Spark dependencies. The initialization services `kafka-volume-init`, `kafka-topics-init`, `pipeline-image` and `airflow-init` should exit with code 0. Wait for the collector to log a workflow checkpoint. Press Ctrl+C to leave the log view.

Check the `builds` topic in [Kafka UI](http://localhost:8085) and look for Parquet data under `cicd-lakehouse/bronze/builds/` in [MinIO](http://localhost:9101). If no builds arrive, check the owner, repository, token permissions and the dates of recent Actions runs. Check `docker compose logs bronze-stream` if Kafka contains builds but MinIO does not.

### 3. Populate Grafana

1. Open [Airflow](http://localhost:8081) with the admin credentials from `.env`.
2. Enable and trigger `cicd_daily_pipeline`. Wait for `export_postgres` to succeed. The first run took about 15–20 minutes on the team's setup.
3. Enable `cicd_weekly_ml_retrain` to refresh predictions as new history arrives.
4. Open [Grafana](http://localhost:3000) and select **Open Runs**. Choose a workflow and a time range covering your data. Dashboard labels are in French.

Bronze reads Kafka every ten seconds. The daily DAG refreshes the dashboard data at 02:00 UTC. Trigger it manually for an earlier refresh.

### Switching repositories

Wait for running Airflow tasks to finish, then run `docker compose down` **before** editing `.env`. Change the owner, repository, token and optional settings, then repeat steps 2 and 3. Use consistent spelling and capitalization to resume the same dataset.

The root Compose stack separates Kafka, MinIO, PostgreSQL, Airflow logs, Grafana and collector checkpoints by repository. Services share local ports and a Docker network, so run one stack at a time. Older installations and standalone module stacks use different storage names. Their data stays in place and the new stack starts a fresh collection. Avoid `docker compose down -v` unless you intend to delete volumes.

## Reading the results

- **Build success** divides successful attempts by successes plus failures. Cancelled and skipped runs do not affect the rate. Duration spans the first job start to the last job finish.
- **Flaky jobs** are GitHub Actions jobs, not individual tests. Over the latest 30 days of job data, a failure counts as flaky when the same job later succeeds on the same commit. A job is flagged after at least 20 eligible executions and a score above 5%.
- **Deployment frequency** uses successful production deployments. Lead time estimates the interval from a default-branch merge to the next production deployment. Change failure rate is the share of finished production deployments that failed. Recovery time runs from failure to the next successful deployment in the same environment.
- **Failure prediction** compares logistic regression and random forest on a chronological 80/20 split. Training needs at least 50 eligible runs and both outcomes in each split. A skipped training run produces no new predictions.
- **Alert** covers all workflows and branches. It checks whether the success rate over the past 24 hours falls below 80%, regardless of the workflow selected.

### Reference dataset

The team's freeCodeCamp snapshot from September 17 to November 17, 2026 had 5,857 successful and 808 failed attempts (87.9% success). One job, `Check PR Template`, exceeded the flakiness threshold. The team measured 2.67 production deployments per day, estimated median lead time of 3.8 hours and a random forest AUC of 0.704. These figures describe that historical dataset only.

To replay the team's archive, use a fresh freeCodeCamp dataset and start with `docker compose up -d --build --scale github-collector=0` in step 2. The ZIP is distributed separately. With Python 3.10+ in a virtual environment, run the following once, then continue to step 3.

```sh
python -m pip install -r ingestion/requirements.txt
python ingestion/history/kafka_history.py replay ingestion/history/github-actions-history.zip
```

The original archive contains 7,441 builds, 22,747 jobs and 306 deployments.

## Architecture

```text
GitHub Actions and Deployments
  -> Python collector -> Kafka (builds, tests, deployments)
  -> Spark Structured Streaming -> MinIO Bronze (raw Parquet)
  -> Spark -> MinIO Silver (deduplicated Hudi tables)
  -> Spark SQL and MLlib -> MinIO Gold (metrics and predictions)
  -> PostgreSQL -> Grafana
```

Airflow coordinates Silver, Gold, validation and export. Local API ports are Kafka 9092, MinIO 9100 and PostgreSQL 5432. Use `docker compose down` to stop the stack and retain data.

| Module | Original team member | Responsibility |
| --- | --- | --- |
| [Ingestion](ingestion/README.md) | Badr Eddine OUAJIH | GitHub API and Kafka |
| [Lakehouse](lakehouse/README.md) | Mohamed OUABEN | MinIO, Bronze and Silver |
| [Analytics](analytics/README.md) | Kamal ZAITAR | Gold metrics, DORA and MLlib |
| [Orchestration](orchestration/README.md) and [dashboard](dashboard/README.md) | Youssef Alahyane | Compose, Airflow, PostgreSQL and Grafana |

## Contributing and license

Read [CONTRIBUTING.md](CONTRIBUTING.md) for local tests and pull request guidance. The source code is available under the [MIT License](LICENSE).
