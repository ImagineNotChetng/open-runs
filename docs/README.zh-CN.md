[English](../README.md) · [Français](README.fr.md) · [العربية](README.ar.md) · [Español](README.es.md) · **简体中文**

<h1 align="center"><img src="assets/banner.svg" width="100%" alt="Open Runs"></h1>

<p align="center" dir="ltr">
  <a href="https://github.com/b4d5hub/open-runs/actions/workflows/collector.yml"><img src="https://github.com/b4d5hub/open-runs/actions/workflows/collector.yml/badge.svg?branch=main" height="28" alt="Collector CI"></a>
  <a href="../LICENSE"><img src="assets/badges/license.svg" alt="MIT"></a>
  <a href="../ingestion/README.md"><img src="assets/badges/python.svg" alt="Python 3.10+"></a>
  <a href="../ingestion/compose.kafka.yml"><img src="assets/badges/kafka.svg" alt="Kafka"></a>
  <a href="../analytics/README.md"><img src="assets/badges/spark.svg" alt="Spark"></a>
  <a href="../orchestration/README.md"><img src="assets/badges/airflow.svg" alt="Airflow"></a>
  <a href="../dashboard/README.md"><img src="assets/badges/grafana.svg" alt="Grafana"></a>
  <a href="../docker-compose.yml"><img src="assets/badges/docker.svg" alt="Docker"></a>
</p>

**GitHub Actions 数据分析**

使用本平台跟踪 GitHub Actions 工作流的可靠性，每次分析一个 GitHub.com 仓库。你可以在 Grafana 中比较成功率和运行时长，找出在同一次提交上既有失败又有成功记录的作业，查看部署频率和构建失败预测。

默认示例仓库为 [freeCodeCamp/freeCodeCamp](https://github.com/freeCodeCamp/freeCodeCamp)。如需分析其他项目，请在 `.env` 中填写仓库所有者和仓库名称。采集时间范围内须有可供读取的 Actions 运行记录。GitHub Deployments 数据为可选项。

## 快速开始

请使用 Docker、Compose v2 和 Linux 容器。在 Windows 上，建议使用配备 16 GB 内存的计算机，并通过 WSL2 为 Docker Desktop 提供至少 8 GB 可用内存。请在仓库根目录下执行以下命令。

### 1. 选择仓库

首次配置时，将 `.env.example` 复制为 `.env`。如果已有配置文件，请保留原文件。

```powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
```

在 Linux 或 macOS 上，运行 `cp -n .env.example .env`。例如，要分析 [pallets/flask](https://github.com/pallets/flask)，请修改 `.env` 中的以下几行。

```dotenv
GITHUB_OWNER=pallets
GITHUB_REPO=flask
DEFAULT_BRANCH=main
```

将 `GITHUB_TOKEN` 设为对目标仓库的 Actions 和 Deployments 数据具有读取权限的访问令牌。如果是私有仓库，请确认令牌有权访问该仓库。启动前，请替换示例密码，并为 `AIRFLOW_SECRET_KEY` 设置随机值。可以运行 `python -c "import secrets; print(secrets.token_hex(32))"` 生成密钥。请妥善保管 `.env` 文件，切勿公开。

| 可选配置项 | 默认值 | 作用 |
| --- | --- | --- |
| `BACKFILL_MONTHS` | `2` | 首次在线采集时回溯的历史月数，按自然月计算 |
| `POLL_INTERVAL_SECONDS` | `300` | 两次轮询之间的间隔，单位为秒 |
| `DEFAULT_BRANCH` | `main` | 模型用此值判断运行是否发生在默认分支上。采集范围仍涵盖所有分支。 |
| `ML_WORKFLOW` | 留空 | 默认选择成功和失败次数之和最多的工作流进行训练。也可填写工作流的完整名称来指定其他工作流。 |
| `PRODUCTION_ENVIRONMENTS` | `production,prod` | 额外的生产环境名称，不区分大小写。平台也会识别 GitHub 的生产环境标记和 `prd-` 前缀。 |

### 2. 启动数据采集

```sh
docker compose config --quiet
docker compose up -d --build
docker compose ps -a
docker compose logs -f github-collector
```

首次构建时会下载 Spark 依赖项。初始化服务 `kafka-volume-init`、`kafka-topics-init`、`pipeline-image` 和 `airflow-init` 应以退出码 0 结束。等待采集器在日志中显示已保存工作流检查点，再按 Ctrl+C 退出日志视图。

在 [Kafka UI](http://localhost:8085) 中检查 `builds` 主题，并在 [MinIO](http://localhost:9101) 的 `cicd-lakehouse/bronze/builds/` 路径下查找 Parquet 文件。如果没有收到构建数据，请检查仓库所有者、仓库名称、令牌权限以及近期 Actions 的运行日期。如果 Kafka 中已有构建数据，但 MinIO 中没有，请运行 `docker compose logs bronze-stream` 查看日志。

### 3. 在 Grafana 中查看数据

1. 使用 `.env` 中的管理员凭据登录 [Airflow](http://localhost:8081)。
2. 启用并触发 `cicd_daily_pipeline`，等待 `export_postgres` 执行成功。在团队的运行环境中，首次执行耗时约 15 至 20 分钟。
3. 启用 `cicd_weekly_ml_retrain`，以便随着历史数据的积累更新预测结果。
4. 打开 [Grafana](http://localhost:3000)，选择 **Open Runs**。选择工作流，并将时间范围设为涵盖所需数据的时段。仪表板标签使用法语。

Bronze 层每 10 秒从 Kafka 读取一次数据。每日运行的 DAG 在 UTC 时间 02:00 更新仪表板数据。如需提前刷新，可手动触发该 DAG。

### 切换仓库

等待正在运行的 Airflow 任务完成，**先**执行 `docker compose down`，再编辑 `.env`。更新仓库所有者、仓库名称、令牌和可选配置项，然后重复步骤 2 和 3。要继续使用之前的数据集，请确保名称的拼写及大小写与之前完全一致。

根目录下的 Compose 配置按仓库分别存储 Kafka、MinIO、PostgreSQL 和 Grafana 的数据，以及 Airflow 日志和采集器检查点。由于各实例共用本地端口和 Docker 网络，每次只能运行一套服务。旧版安装和独立运行的模块使用不同的存储名称。原有数据会保留在原处，新实例会重新采集数据。只有在确定要删除数据卷时才运行 `docker compose down -v`。

## 解读结果

- **构建成功率**：成功次数除以成功与失败次数之和。已取消或跳过的运行不计入成功率。平台根据最后更新时间估算运行时长，并排除超过 24 小时的时长数据。
- **不稳定作业**：统计单位是 GitHub Actions 作业，而非单个测试用例。如果某个作业在同一次提交上也有成功记录，那么它在该提交上的失败会计入不稳定性评分。当有效运行次数至少为 20 次且评分超过 5% 时，平台会将该作业标记为不稳定。
- **部署频率**：仅统计生产环境中成功的部署。交付前置时间按同一提交 SHA 首次启动 CI 到部署成功之间的时间估算。没有部署记录时无法计算部署频率，找不到匹配的提交时无法估算前置时间。平台暂无事故和服务恢复数据。
- **失败预测**：平台按时间顺序划分数据，用较早的 80% 训练模型，用最近的 20% 评估模型，并比较逻辑回归与随机森林的表现。训练至少需要 50 次有效运行，且训练集和评估集都必须包含成功和失败记录。跳过训练时不会生成新的预测结果。
- **告警**：覆盖所有工作流和分支。平台将最近 24 小时有效运行数据的成功率与 80% 的阈值进行比较，仪表板中选择的工作流不会影响告警范围。

### 参考数据集

团队采集的 freeCodeCamp 数据快照涵盖 2026 年 9 月 17 日至 11 月 17 日，其中成功 5,857 次，失败 808 次，成功率为 87.9%。仅有一个作业 `Check PR Template` 超过了不稳定性阈值。团队测得生产环境日均部署 2.67 次，估算的交付前置时间中位数为 3.8 小时，随机森林模型的 AUC 为 0.704。这些数字仅适用于上述历史数据集。

如需回放团队的存档，请为 freeCodeCamp 使用空的存储空间，并在步骤 2 中使用 `docker compose up -d --build --scale github-collector=0` 启动平台。ZIP 文件单独提供。请在 Python 3.10 或更高版本的虚拟环境中执行一次以下命令，然后继续步骤 3。

```sh
python -m pip install -r ingestion/requirements.txt
python ingestion/history/kafka_history.py replay ingestion/history/github-actions-history.zip
```

原始存档包含 7,441 条构建记录、22,747 条作业记录和 306 条部署记录。

## 系统架构

```text
GitHub Actions 和 Deployments
  -> Python 采集器 -> Kafka（builds、tests、deployments）
  -> Spark Structured Streaming -> MinIO Bronze（原始 Parquet 数据）
  -> Spark -> MinIO Silver（去重后的 Hudi 表）
  -> Spark SQL 和 MLlib -> MinIO Gold（指标和预测结果）
  -> PostgreSQL -> Grafana
```

Airflow 负责协调 Silver 和 Gold 层的数据处理、验证和导出。Kafka、MinIO 和 PostgreSQL 的本地端口分别为 9092、9100 和 5432。运行 `docker compose down` 可停止服务并保留数据。

| 模块 | 原团队成员 | 职责 |
| --- | --- | --- |
| [数据采集](../ingestion/README.md) | Badr Eddine OUAJIH | GitHub API 和 Kafka |
| [湖仓](../lakehouse/README.md) | Mohamed OUABEN | MinIO、Bronze 和 Silver |
| [数据分析](../analytics/README.md) | Kamal ZAITAR | Gold 层指标、DORA 和 MLlib |
| [任务编排](../orchestration/README.md)和[仪表板](../dashboard/README.md) | Youssef Alahyane | Compose、Airflow、PostgreSQL 和 Grafana |

## 参与贡献和许可证

请参阅[贡献指南](../CONTRIBUTING.md)，了解如何在本地运行测试以及提交拉取请求（Pull Request）。本项目的源代码采用 [MIT 许可证](../LICENSE)。
