# Ingestion GitHub Actions → Kafka

Ce module collecte des **données CI/CD réelles de GitHub Actions** depuis le dépôt [`freeCodeCamp/freeCodeCamp`](https://github.com/freeCodeCamp/freeCodeCamp) et les publie dans Apache Kafka. **Aucun événement synthétique n'est généré.** Il constitue le composant d'ingestion du projet **Suivi de la qualité logicielle**.

## Flux de données

`API REST GitHub → collecteurs et transformations Python → Kafka → lac de données et analyses en aval`

| Topic Kafka   | Source                                               | Clé du message             | Signification                                                                             |
| ------------- | ---------------------------------------------------- | -------------------------- | ----------------------------------------------------------------------------------------- |
| `builds`      | Exécutions et tentatives de workflows GitHub Actions | `run_id:attempt_number`    | Exécution et état d'un workflow/build                                                     |
| `tests`       | Jobs GitHub Actions                                  | Identifiant du job GitHub  | Exécution et résultat d'un job ; **il ne s'agit pas des résultats de chaque cas de test** |
| `deployments` | Déploiements GitHub et leurs statuts                 | Identifiant du déploiement | État du déploiement et historique des statuts disponibles                                 |

## Par où commencer ?

Ouvrir [le notebook de démonstration](notebooks/ingestion_demo.ipynb) pour explorer les trois messages et vérifier l’archive sans démarrer Kafka. Pour suivre une collecte réelle, commencer par [main.py](src/main.py).

| Fichier | Rôle |
| --- | --- |
| [main.py](src/main.py) | Choix du mode, sélection des événements et coordination des publications |
| [github_client.py](src/github_client.py) | Requêtes GitHub, pagination, quotas et tentatives après erreur |
| [transformer.py](src/transformer.py) | Champs JSON des trois topics, durées des jobs et historique des statuts |
| [producer.py](src/producer.py) | Sérialisation UTF-8, envoi à Kafka et vérification des confirmations |
| [state.py](src/state.py) | Empreintes, points de reprise, suivis en cours et verrou local |

## Installation sous PowerShell

Exécuter les commandes à la racine du dépôt. Si nécessaire, créer l’environnement avec `python -m venv .venv`.

```powershell
.\.venv\Scripts\Activate.ps1
python -m pip install -r ingestion/requirements.txt
python ingestion/src/main.py --help
```

Pour le notebook uniquement, installer `python -m pip install ipykernel`. Dans VS Code, choisir le noyau Python de `.venv` et exécuter toutes les cellules. La démonstration hors ligne utilise des exemples en mémoire puis analyse les données réelles si le ZIP est disponible. Activer `LIVE_GITHUB` pour lire l’API. Les cellules ne publient rien.

## Lancer le collecteur

Configurer le fichier local `.env` à la racine en conservant les autres paramètres du projet. Utiliser `GITHUB_OWNER=freeCodeCamp`, `GITHUB_REPO=freeCodeCamp`, un jeton de lecture `GITHUB_TOKEN`, `KAFKA_BOOTSTRAP_SERVERS=localhost:9092`, `POLL_INTERVAL_SECONDS=300` et `BACKFILL_MONTHS=2`. Ne jamais publier le jeton.

### Docker depuis la racine

```powershell
docker compose up -d --build github-collector kafka-ui
docker compose logs -f github-collector
```

Le service utilise `kafka:19092` et partage `ingestion/state/collector.db` avec le mode local. Vérifier les trois topics dans [Kafka UI](http://localhost:8085). Ctrl+C quitte le suivi des journaux. Pour arrêter le service, utiliser `docker compose stop github-collector`.

Au premier démarrage sans point de contrôle, `--live` commence deux mois calendaires avant la date UTC du jour. Le collecteur valide les workflows jour par jour, puis traite les déploiements. La première collecte peut durer plusieurs heures selon le quota GitHub. Chaque flux reprend à son dernier point de contrôle en cas d’échec. Après le rattrapage, les cycles démarrent toutes les 300 secondes, sans chevauchement.

Les empreintes SQLite évitent de renvoyer les données inchangées déjà confirmées. Une interruption entre la confirmation Kafka et l’écriture SQLite peut laisser un doublon. Conserver ensemble les données Kafka et la base SQLite. Une base existante ne repeuple pas automatiquement un broker vidé.

### Exécution locale sans le service Docker

Arrêter le service avant de lancer Python sur la même base. Si Kafka ne fonctionne pas déjà, exécuter `docker compose -f ingestion/compose.kafka.yml up -d`. Pour une démonstration sur archive, garder le collecteur arrêté et suivre le [guide de démarrage](../README.md).

Choisir un seul mode à la fois. Ces commandes écrivent dans Kafka et dans SQLite.

```powershell
# Un cycle, également utilisable par un ordonnanceur
python ingestion/src/main.py --once

# Collecte périodique, arrêt avec Ctrl+C
python ingestion/src/main.py --live

# Historique des trois topics jusqu’à hier inclus, en UTC
python ingestion/src/main.py --backfill

# Exemple limité à trois jours, avec journal dans ingestion/state/
python ingestion/src/main.py --backfill --start 2026-11-01 --end 2026-11-03 --batch-days 3 --max-batches 1
```

Le nouveau point d’entrée remplace les scripts de `src/collector/` et `tools/`. Pour un ordonnanceur externe, remplacer `poll_once.py` par `python ingestion/src/main.py --once`. Un échec de collecte renvoie le code 1. Un verrou déjà pris renvoie 2. En mode continu, un flux en échec est réessayé au cycle suivant.

Sur une base vide, `--once` examine 48 heures de workflows et sept jours de déploiements. Pour obtenir les deux mois automatiques, commencer par `--live` ou le service Docker. Un premier `--once` crée déjà des points de contrôle. Les cycles suivants tiennent compte des interruptions, avec un chevauchement de 15 minutes. Le collecteur suit également les workflows inachevés et les déploiements surveillés. Il compare les empreintes des messages et enregistre les changements après confirmation par Kafka. Une interruption entre confirmation et écriture SQLite peut provoquer un nouvel envoi. Les consommateurs doivent donc utiliser les clés stables.

## Partager l’historique

L’utilitaire [kafka_history.py](history/kafka_history.py) est indépendant des cinq modules. L’archive locale contient 30 494 messages, dont 7 441 builds, 22 747 jobs et 306 déploiements. Elle reste hors Git. Sur une autre machine, placer le ZIP fourni par l’équipe dans `ingestion/history/`. Le notebook accepte aussi l’ancien emplacement `ingestion/state/handoff/`.

```powershell
# Restaurer uniquement sur un broker vide
python ingestion/history/kafka_history.py replay ingestion/history/github-actions-history.zip

# Exporter les messages conservés vers un nouveau fichier
python ingestion/history/kafka_history.py export ingestion/history/snapshot.zip
```

La restauration ne reconstruit pas `state/collector.db`. Conserver cette base pour la reprise du collecteur. Les journaux, le verrou et la base restent locaux.

## Couverture historique et limites

État relevé après les tests de rattrapage de novembre 2026 :

| Topic avec checkpoint | Nombre de clés d'événements distinctes |
| --------------------- | -------------------------------------: |
| `builds`              |                                  7 438 |
| `tests`               |                                 22 744 |
| `deployments`         |                                    303 |
| **Total**             |                             **30 485** |

Ces chiffres correspondent aux **clés d'événements enregistrées dans SQLite**, et non à un comptage indépendant des messages encore conservés par le broker Kafka.

Pour la période historique des workflows allant du **17 septembre au 16 novembre 2026**, **57 dates sur 61 ont été traitées**. Quatre dates restent **non vérifiées** : **5, 6, 7 et 15 octobre 2026**. Des observations antérieures de l'API GitHub indiquaient des workflows ces jours-là, alors que les requêtes filtrées ultérieures ont retourné zéro résultat. Le collecteur a rejeté une réponse incohérente le 5 octobre (`expected 12, received 0`). **Ces dates ne doivent pas être considérées comme des journées vérifiées sans activité et il ne faut pas annoncer une couverture historique de 100 %.**

Des validations supplémentaires sont nécessaires pour les workflows de très longue durée, les interruptions pendant lesquelles certaines données historiques de l'API deviennent indisponibles et les changements de statut des déploiements plus anciens que la fenêtre de surveillance configurée.
