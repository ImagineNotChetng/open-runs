# Suivi de la qualité CI/CD — Big Data (IL-10)

Plateforme Big Data qui récupère les résultats des pipelines CI/CD (GitHub Actions) du dépôt
open source [freeCodeCamp/freeCodeCamp](https://github.com/freeCodeCamp/freeCodeCamp) pour
**mesurer la stabilité du projet, repérer les jobs instables (flaky), calculer les indicateurs
DORA et prédire l'échec d'un build**. Les résultats sont affichés dans Grafana.

## Architecture

```text
API GitHub ──► Collecteur Python ──► Kafka (builds / tests / deployments)
                                        │  Spark Structured Streaming
                                        ▼
                         MinIO — Bronze (Parquet brut)
                                        │  Spark (nettoyage, dédoublonnage, upserts)
                                        ▼
                         MinIO — Silver (tables Hudi)
                                        │  Spark SQL + MLlib
                                        ▼
                         MinIO — Gold (tables Hudi : stabilité, flaky, DORA, ML)
                                        │  export JDBC
                                        ▼
                         PostgreSQL ──► Grafana (tableau de bord + alerte)

Spark alimente Bronze en continu. Airflow vérifie Bronze puis orchestre Silver → Gold → PostgreSQL.
Docker Compose lance toute la plateforme avec une seule commande.
```

| Couche | Outil | Dossier | Documentation |
|---|---|---|---|
| Ingestion | Collecteur Python + Kafka | `ingestion/` | [ingestion/README.md](ingestion/README.md) |
| Data Lake / Lakehouse | MinIO + Hudi (Bronze, Silver) | `lakehouse/` | [lakehouse/README.md](lakehouse/README.md) |
| Traitement | Spark SQL, DataFrames, MLlib (Gold) | `analytics/` | [analytics/README.md](analytics/README.md) |
| Orchestration | Airflow + export PostgreSQL | `orchestration/` | [orchestration/README.md](orchestration/README.md) |
| Restitution | Grafana + alerte | `dashboard/` | [dashboard/README.md](dashboard/README.md) |

## Équipe

| Membre | Partie | Besoins |
|---|---|---|
| Badr Eddine OUAJIH | API GitHub, collecteur, topics Kafka | EF-01 à EF-03 |
| Mohamed OUABEN | MinIO, Bronze, tables Hudi Silver | EF-04, EF-05 |
| Kamal ZAITAR | Gold, DORA, jobs instables, MLlib | EF-06 à EF-09 |
| Youssef Alahyane | Docker Compose, Airflow, PostgreSQL, Grafana, alerte | EF-10 à EF-12 |

## Lancer la plateforme

### Prérequis

- Docker Desktop (au moins 8 Go de RAM pour WSL2 ; ordinateur de 16 Go)
- Un jeton GitHub de lecture pour la collecte en direct.
- Pour la démonstration sur archive uniquement, Python 3.10+ et le ZIP de l'équipe dans `ingestion/history/`.

### 1. Configuration

```powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
```

Remplir `GITHUB_TOKEN` et les mots de passe dans `.env` (PostgreSQL, Airflow, Grafana). Le fichier `.env` n'est
jamais envoyé sur Git. Clé secrète Airflow :
`python -c "import secrets; print(secrets.token_hex(32))"`

### 2. Démarrage — une seule commande

Choisir un seul mode. Pour la démo sur archive, remplacer la commande ci-dessous par
`docker compose up -d --build --scale github-collector=0` dès le premier démarrage.

```powershell
docker compose up -d --build
```

Le premier lancement construit l'image Spark utilisée par Airflow (avec toutes les dépendances
téléchargées une fois). La collecte en direct nécessite une connexion à GitHub.

```powershell
docker compose ps -a
```

`kafka-volume-init`, `kafka-topics-init`, `pipeline-image` et `airflow-init` sont **Exited (0)** (tâches d'initialisation) ;
tous les autres services sont **Up** / **healthy**.

### 3. Vérifier les données dans Kafka

**En direct**, suivre `docker compose logs -f github-collector`. Sur une nouvelle installation,
le collecteur charge deux mois puis interroge GitHub toutes les cinq minutes. Avec une base
existante, il reprend aux derniers points de contrôle. Attendre la fin du premier cycle pour
les deux flux et vérifier `builds`, `tests` et `deployments` dans [Kafka UI](http://localhost:8085).
Passer ensuite à l'étape 4.

**Sur archive uniquement**, avec un Kafka vide et le collecteur arrêté, exécuter une seule fois les commandes suivantes.

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r ingestion/requirements.txt
python ingestion/history/kafka_history.py replay ingestion/history/github-actions-history.zip
```

Résultat attendu : `builds=7441, tests=22747, deployments=306`.

### 4. Lancer le pipeline

Le service `bronze-stream` lit les trois topics toutes les 10 secondes, y compris en mode archive.
Suivre `docker compose logs -f bronze-stream`. Avant la première exécution du DAG, vérifier
les fichiers Parquet de chaque topic dans MinIO, sous `cicd-lakehouse/bronze/`.
Le délai cible de moins d'une minute commence à l'arrivée dans Kafka. Grafana reste alimenté par le DAG quotidien.

Dans Airflow (http://localhost:8081) : activer puis lancer **`cicd_daily_pipeline`**
(~15–20 min au premier lancement), puis activer **`cicd_weekly_ml_retrain`**.

### 5. Consulter les résultats

Ouvrir Grafana (http://localhost:3000) : le tableau de bord **CI/CD Quality — freeCodeCamp**
s'affiche directement.

## Services et ports

| Service | URL / port |
|---|---|
| Kafka | `localhost:9092` |
| Kafka UI | http://localhost:8085 |
| MinIO (API / console) | `localhost:9100` / http://localhost:9101 |
| Airflow | http://localhost:8081 |
| PostgreSQL | `localhost:5432` |
| Grafana | http://localhost:3000 |

Tous les ports sont ouverts uniquement sur `127.0.0.1`.

## Résultats principaux (données du 17/09 au 17/11/2026)

| Indicateur | Valeur |
|---|---|
| Taux de réussite des builds | 87,9 % (5 857 succès / 808 échecs) |
| Jobs instables détectés | 1 (`Check PR Template`, score 0,0997) |
| Fréquence de déploiement en production | 2,67 par jour |
| Délai de mise en production (médiane) | ~3,8 h (approximation) |
| Taux d'échec des changements / temps de restauration | Non disponibles (2 déploiements en échec seulement) |
| Prédiction d'échec (Random Forest) | AUC 0,704 (objectif ≥ 0,70) |

## Commandes utiles

```powershell
docker compose down               # arrêter (les données sont conservées)
docker compose down -v            # tout supprimer, données comprises
docker compose build pipeline-image   # après une modification du code Spark
docker compose logs -f airflow-scheduler
```
