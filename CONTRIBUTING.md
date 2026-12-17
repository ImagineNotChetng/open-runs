# Contributing to Open Runs

We welcome bug reports, documentation fixes, tests and improvements to the pipeline. For a change that affects stored data or multiple modules, open an issue first so we can agree on the migration and expected results.

## Reproduce a problem

Include the relevant module, operating system, Docker and Compose versions, steps to reproduce, expected behavior and actual result. For data issues, include the collection window, anonymized sample events and the failing Airflow task or Grafana query.

Remove tokens, private repository names, commit data and passwords from examples and logs. Never attach a complete Compose configuration, a database or a notebook with sensitive output. Report suspected credential exposures privately to the maintainers.

## Develop locally

1. Fork the repository, clone your fork and create a branch with `git switch -c fix/short-description`.
2. Follow the [README](README.md#quick-start) for a full-stack setup. Use a separate test repository and avoid replaying archives into a live dataset.
3. For offline collector development, use Python 3.10 or later. From the repository root, create a virtual environment with `python -m venv .venv`. Activate it with `.\.venv\Scripts\Activate.ps1` on Windows or `source .venv/bin/activate` on Linux or macOS.

```sh
python -m pip install -r ingestion/requirements.txt
python -m unittest discover -s ingestion/tests -v
docker compose config --quiet
git diff --check
```

The Python tests mock external calls. Keep fixtures small and independent of live GitHub, Kafka and private data. Compose validation requires a configured `.env`.

[Collector CI](.github/workflows/collector.yml) builds the ingestion image and runs the tests inside it with networking disabled. It runs on pull requests and pushes to `main`. You can also trigger it manually.

## Check your changes

- **Documentation** — Keep the language links and badges consistent across all five main READMEs. See the [Open Runs visual identity guide](docs/brand-guidelines.md) for artwork and colors.
- **Collector** — Cover retries and checkpoint recovery. Keep message keys stable and advance checkpoints only after Kafka acknowledges delivery.
- **Lakehouse and analytics** — Rebuild with `docker compose up -d --build`, run the daily DAG and inspect `verify_silver`, `verify_gold` and `export_postgres`. Test sparse data as well as a repository with deployments. Document changes to schemas, job keys or metric definitions.
- **Dashboard** — Verify the workflow selector and date range in Grafana. Keep the alert query and its dashboard panel consistent. Attach a redacted screenshot for visual changes.

## Submit a pull request

Keep the change focused. Describe the problem, link any related issue and list the checks you ran, including any you could not run. Explain new settings in `.env.example` and the README. Review the staged diff for secrets, generated files and unrelated changes before committing.

Contributions are distributed under the project's [MIT License](LICENSE).
