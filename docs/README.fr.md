[English](../README.md) · **Français** · [العربية](README.ar.md) · [Español](README.es.md) · [简体中文](README.zh-CN.md)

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

**Analyse des workflows GitHub Actions**

Suivez la fiabilité des workflows GitHub Actions d’un dépôt GitHub.com à la fois. Dans Grafana, comparez les taux de réussite et les durées, repérez les jobs qui échouent puis réussissent sur le même commit et consultez la fréquence des déploiements et les prédictions d’échec des builds.

Par défaut, la plateforme analyse [freeCodeCamp/freeCodeCamp](https://github.com/freeCodeCamp/freeCodeCamp). Pour changer de projet, indiquez le propriétaire et le nom du dépôt dans `.env`. Le collecteur doit pouvoir lire des exécutions GitHub Actions sur la période choisie. Les données GitHub Deployments sont facultatives.

## Démarrage rapide

Utilisez Docker avec Compose v2 et des conteneurs Linux. Sous Windows, nous recommandons une machine de 16 Go de mémoire vive, dont au moins 8 Go accessibles à Docker Desktop via WSL2. Exécutez les commandes à la racine du dépôt.

### 1. Choisir un dépôt

Copiez `.env.example` dans `.env` une seule fois. Si vous avez déjà un fichier de configuration, conservez-le.

```powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
```

Sous Linux ou macOS, exécutez `cp -n .env.example .env`. Pour analyser [pallets/flask](https://github.com/pallets/flask), par exemple, modifiez les lignes suivantes dans `.env`.

```dotenv
GITHUB_OWNER=pallets
GITHUB_REPO=flask
DEFAULT_BRANCH=main
```

Renseignez `GITHUB_TOKEN` avec un jeton autorisé à lire les données Actions et Deployments du dépôt choisi. Pour un dépôt privé, vérifiez que le jeton y a accès. Avant le démarrage, remplacez les mots de passe fournis en exemple et attribuez une valeur aléatoire à `AIRFLOW_SECRET_KEY`. Vous pouvez générer cette clé avec `python -c "import secrets; print(secrets.token_hex(32))"`. Gardez le fichier `.env` confidentiel.

| Paramètre facultatif | Valeur par défaut | Effet |
| --- | --- | --- |
| `BACKFILL_MONTHS` | `2` | Nombre de mois calendaires d’historique à récupérer lors de la première collecte en direct |
| `POLL_INTERVAL_SECONDS` | `300` | Intervalle en secondes entre deux collectes |
| `DEFAULT_BRANCH` | `main` | Branche que le modèle considère comme branche par défaut. La collecte couvre toutes les branches. |
| `ML_WORKFLOW` | vide | Le modèle utilise le workflow qui cumule le plus de succès et d’échecs. Pour en choisir un autre, indiquez son nom exact. |
| `PRODUCTION_ENVIRONMENTS` | `production,prod` | Noms supplémentaires des environnements de production, sans distinction de casse. Le marqueur de production de GitHub et le préfixe `prd-` sont également pris en compte. |

### 2. Démarrer la collecte

```sh
docker compose config --quiet
docker compose up -d --build
docker compose ps -a
docker compose logs -f github-collector
```

La première construction télécharge les dépendances de Spark. Les services d’initialisation `kafka-volume-init`, `kafka-topics-init`, `pipeline-image` et `airflow-init` doivent se terminer avec le code 0. Attendez que le collecteur signale dans les journaux l’enregistrement d’un point de reprise pour les workflows. Appuyez sur Ctrl+C pour quitter le suivi des journaux.

Vérifiez le topic `builds` dans [Kafka UI](http://localhost:8085) et la présence de fichiers Parquet sous `cicd-lakehouse/bronze/builds/` dans [MinIO](http://localhost:9101). Si aucun build n’arrive, vérifiez le propriétaire, le nom du dépôt, les autorisations du jeton et les dates des dernières exécutions Actions. Si les builds apparaissent dans Kafka mais pas dans MinIO, exécutez `docker compose logs bronze-stream`.

### 3. Alimenter Grafana

1. Connectez-vous à [Airflow](http://localhost:8081) avec les identifiants d’administration de `.env`.
2. Activez puis lancez `cicd_daily_pipeline`. Attendez que la tâche `export_postgres` réussisse. Sur la machine de l’équipe, la première exécution a pris environ 15 à 20 minutes.
3. Activez `cicd_weekly_ml_retrain` pour actualiser les prédictions à mesure que l’historique s’enrichit.
4. Ouvrez [Grafana](http://localhost:3000) et sélectionnez **Open Runs**. Choisissez un workflow et une période couvrant vos données. Les libellés du tableau de bord sont en français.

La couche Bronze lit Kafka toutes les dix secondes. Le DAG quotidien actualise les données du tableau de bord à 02 h 00 UTC. Pour les actualiser plus tôt, lancez-le manuellement.

### Changer de dépôt

Attendez la fin des tâches Airflow en cours, puis exécutez `docker compose down` **avant** de modifier `.env`. Mettez à jour le propriétaire, le nom du dépôt, le jeton et les paramètres facultatifs, puis répétez les étapes 2 et 3. Pour retrouver un jeu de données existant, reprenez exactement les mêmes noms, majuscules et minuscules comprises.

La configuration Compose à la racine sépare par dépôt les données de Kafka, MinIO, PostgreSQL et Grafana, les journaux Airflow et les points de reprise du collecteur. Les services partagent les ports locaux et un réseau Docker. Lancez donc une seule instance de la plateforme à la fois. Les anciennes installations et les modules lancés séparément utilisent d’autres noms de stockage. Leurs données restent en place et la nouvelle instance démarre une collecte distincte. N’utilisez `docker compose down -v` que si vous voulez supprimer les volumes.

## Interpréter les résultats

- **Taux de réussite des builds** — Le nombre de tentatives réussies est divisé par la somme des succès et des échecs. Les exécutions annulées ou ignorées sont exclues. La durée est estimée à partir de l’heure de dernière mise à jour. Les durées supérieures à 24 heures sont exclues.
- **Jobs instables** — L’analyse porte sur les jobs GitHub Actions, pas sur les tests individuels. Un échec est considéré comme instable si le même job a aussi réussi sur le même commit. La plateforme signale un job à partir de 20 exécutions admissibles si son score dépasse 5 %.
- **Fréquence des déploiements** — Seuls les déploiements réussis en production sont comptés. Le délai de mise en production est estimé entre le premier démarrage de la CI pour le même SHA et la réussite du déploiement. Sans déploiement, la fréquence est indisponible. Sans commit correspondant, le délai ne peut pas être estimé. Les données sur les incidents et le rétablissement du service sont indisponibles.
- **Prédiction d’échec** — La plateforme compare une régression logistique et une forêt aléatoire. Les 80 % d’exécutions les plus anciennes servent à l’entraînement et les 20 % restantes à l’évaluation. Il faut au moins 50 exécutions admissibles et des succès comme des échecs dans les deux groupes. Si l’entraînement est ignoré, aucune nouvelle prédiction n’est produite.
- **Alerte** — Elle couvre tous les workflows et toutes les branches. Elle compare le taux de réussite des 24 dernières heures de données admissibles au seuil de 80 %, indépendamment du workflow sélectionné dans Grafana.

### Jeu de données de référence

Du 17 septembre au 17 novembre 2026, l’échantillon freeCodeCamp de l’équipe comptait 5 857 tentatives réussies et 808 échecs, soit 87,9 % de réussite. Un seul job, `Check PR Template`, a dépassé le seuil d’instabilité. L’équipe a mesuré 2,67 déploiements en production par jour, un délai médian de mise en production estimé à 3,8 heures et une AUC de 0,704 pour la forêt aléatoire. Ces chiffres concernent uniquement cet échantillon historique.

Pour rejouer l’archive de l’équipe, utilisez un espace de stockage vide pour freeCodeCamp. À l’étape 2, démarrez la plateforme avec `docker compose up -d --build --scale github-collector=0`. Le fichier ZIP est fourni séparément. Dans un environnement virtuel Python 3.10 ou ultérieur, exécutez une seule fois les commandes suivantes, puis passez à l’étape 3.

```sh
python -m pip install -r ingestion/requirements.txt
python ingestion/history/kafka_history.py replay ingestion/history/github-actions-history.zip
```

L’archive d’origine contient 7 441 builds, 22 747 jobs et 306 déploiements.

## Architecture

```text
GitHub Actions et Deployments
  -> Collecteur Python -> Kafka (builds, tests, deployments)
  -> Spark Structured Streaming -> MinIO Bronze (Parquet brut)
  -> Spark -> MinIO Silver (tables Hudi dédupliquées)
  -> Spark SQL et MLlib -> MinIO Gold (indicateurs et prédictions)
  -> PostgreSQL -> Grafana
```

Airflow coordonne les traitements Silver et Gold, la validation et l’export. Kafka utilise le port local 9092, MinIO le 9100 et PostgreSQL le 5432. Exécutez `docker compose down` pour arrêter la plateforme en conservant les données.

| Module | Membre de l’équipe d’origine | Responsabilité |
| --- | --- | --- |
| [Ingestion](../ingestion/README.md) | Badr Eddine OUAJIH | API GitHub et Kafka |
| [Lakehouse](../lakehouse/README.md) | Mohamed OUABEN | MinIO, Bronze et Silver |
| [Analyse](../analytics/README.md) | Kamal ZAITAR | Indicateurs Gold, DORA et MLlib |
| [Orchestration](../orchestration/README.md) et [tableau de bord](../dashboard/README.md) | Youssef Alahyane | Compose, Airflow, PostgreSQL et Grafana |

## Contribuer et consulter la licence

Consultez [CONTRIBUTING.md](../CONTRIBUTING.md) pour exécuter les tests en local et proposer des modifications par pull request. Le code source est distribué sous [licence MIT](../LICENSE).
