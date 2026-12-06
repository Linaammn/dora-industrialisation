# Projet DORA – Industrialisation

Projet final du cours **Big Data Framework** (EFREI, M2 BDML).
Chaîne Big Data complète sur les logs applicatifs DORA : **HDFS → Spark → Hive → HBase**.

> Groupe : _à compléter (3 membres)_
> Énoncé : [`tp/08-dora-industrialisation`](https://github.com/elomedah/big-data/tree/main/tp/08-dora-industrialisation)

| Brique | État | Contenu |
|---|---|---|
| HDFS | ✅ | zones `raw`, `reference`, `processed`, `audit` |
| Spark | ✅ | typage, rejets, enrichissement, indicateurs, incidents, audit |
| Hive | ✅ | 17 tables externes + 7 fichiers de requêtes |
| HBase | ⏳ | à venir |

Les choix techniques sont justifiés dans [`docs/choix_techniques.md`](docs/choix_techniques.md)
et les résultats commentés dans [`docs/analyse_resultats.md`](docs/analyse_resultats.md).

---

## 1. Architecture

```text
                       ┌───────────────────────── HDFS /user/<id>/datalake ─────────────────────────┐
  datalake/ fourni     │  raw/application_logs/year=/month=/day=   (CSV, lecture seule)             │
  (90 jours, 900 000 ──┼─►reference/<6 référentiels>/              (CSV, lecture seule)             │
   événements)         │                │                                                           │
                       │                ▼  Spark (spark/jobs/dora_pipeline_job.py)                  │
                       │   typage ─► enrichissement ─► règles qualité ─┬─► processed/events          │
                       │                                               │   (Parquet, 1 fichier/jour)│
                       │                                               └─► audit/rejects            │
                       │   processed/events ─► indicateurs + incidents ─► processed/<5 tables>      │
                       │   résumé d'exécution + contrôles ────────────► audit/<runs, checks...>     │
                       └────────────────────────────────────────────────────────────────────────────┘
                                        ▲ tables EXTERNES (aucune copie)
                                   Hive : base dora_<id>, requêtes hive/queries/
```

## 2. Organisation du dépôt

```text
dora-industrialisation/
├── conf/env.sh                        # chemins et ressources (Docker / cluster)
├── scripts/
│   ├── 00_copier_projet_dans_conteneur.sh   # sur le Mac : projet + données -> conteneur
│   ├── 01_charger_datalake_hdfs.sh          # datalake -> HDFS, raw en lecture seule
│   ├── 10_lancer_spark.sh                   # spark-submit sur YARN
│   ├── 20_creer_tables_hive.sh              # base + tables externes + MSCK REPAIR
│   ├── 21_lancer_requetes_hive.sh           # requêtes -> hive/resultats/*.txt
│   ├── 30_demo_rejets.sh                    # démonstration des rejets (bac à sable)
│   └── run_all.sh                           # 01 -> 10 -> 20 -> 21
├── spark/
│   ├── jobs/dora_pipeline_job.py      # point d'entrée spark-submit
│   ├── src/dora_pipeline/
│   │   ├── config.py                  # chemins HDFS, seuils d'incident
│   │   ├── schemas.py                 # schémas explicites, champs obligatoires
│   │   ├── io.py                      # lectures / écritures HDFS
│   │   ├── transforms.py              # typage, jointures, colonnes dérivées
│   │   ├── quality.py                 # règles bloquantes, avertissements, jours rejoués
│   │   ├── metrics.py                 # indicateurs app / équipe / budget / déploiement
│   │   ├── incidents.py               # détection d'incidents horaires
│   │   └── audit.py                   # résumé d'exécution, contrôles
│   └── tests/                         # pytest + jeu de données volontairement corrompu
├── hive/
│   ├── ddl/01..06_*.sql               # création des tables
│   ├── queries/q01..q07_*.sql         # requêtes d'analyse
│   └── resultats/                     # sorties des requêtes (générées)
├── hbase/                             # à venir
└── docs/
```

## 3. Lancer le projet sur Docker (conteneur `tp-hadoop` du TP01)

**Prérequis** : le conteneur tourne (`docker compose up -d` dans `big-data/tp/01-big-data-hadoop`)
et le dépôt de l'enseignant est cloné à côté de ce projet (`../big-data`).

```bash
# 1. Sur le Mac : copier le projet et les données dans le conteneur
./scripts/00_copier_projet_dans_conteneur.sh

# 2. Entrer dans le conteneur
docker exec -it --user hadoop tp-hadoop bash
cd ~/dora-industrialisation

# 3. Tout enchaîner (≈ 5 min Spark + requêtes Hive en MapReduce)
./scripts/run_all.sh
```

Ou étape par étape :

```bash
./scripts/01_charger_datalake_hdfs.sh            # ignoré si raw existe déjà dans HDFS
./scripts/10_lancer_spark.sh                     # toutes les dates
./scripts/10_lancer_spark.sh 2026-01-15          # une seule journée (seul ce dossier est réécrit)
./scripts/20_creer_tables_hive.sh
./scripts/21_lancer_requetes_hive.sh             # ou : ./scripts/21_lancer_requetes_hive.sh q05
./scripts/30_demo_rejets.sh                      # montre les 9 règles de rejet en action
```

## 4. Lancer le projet sur le cluster

Le code est identique, seuls l'utilisateur, la connexion Hive et les ressources changent.

```bash
git clone <url-du-depot> && cd dora-industrialisation
export DATALAKE_USER=<compte_etudiant>
export BEELINE_URL='<url HiveServer2 du cluster>'
export SPARK_NUM_EXECUTORS=4 SPARK_EXECUTOR_MEMORY=2g SPARK_EXECUTOR_CORES=2
./scripts/run_all.sh <dossier_local_du_datalake_cluster>
```

## 5. Ce que produit une exécution

| Zone | Chemin HDFS | Contenu | Table Hive |
|---|---|---|---|
| raw | `raw/application_logs/year=/month=/day=` | logs CSV fournis | `raw_application_logs` |
| reference | `reference/<nom>/` | 6 référentiels CSV | `ref_*` |
| processed | `processed/events/event_date=` | événements valides enrichis (54 colonnes + partition) | `processed_events` |
| processed | `processed/daily_app_metrics` | indicateurs jour × appli × env | `processed_daily_app_metrics` |
| processed | `processed/daily_team_metrics` | indicateurs jour × équipe × env | `processed_daily_team_metrics` |
| processed | `processed/team_budget_kpis` | prod par équipe vs budget run | `processed_team_budget_kpis` |
| processed | `processed/deployment_metrics` | comportement par version déployée | `processed_deployment_metrics` |
| processed | `processed/incidents` | incidents horaires détectés | `processed_incidents` |
| audit | `audit/rejects/source_date=` | lignes rejetées + motif | `audit_rejects` |
| audit | `audit/quality_checks` | résultat de chaque règle, par exécution | `audit_quality_checks` |
| audit | `audit/run_summary` | historique des exécutions | `audit_run_summary` |
| audit | `audit/replayed_days` | empreinte de chaque journée | `audit_replayed_days` |
| audit | `audit/runs/run_id=<id>/run_summary.json` | rapport lisible d'une exécution | – |

Résultat de référence sur le jeu Docker :

```text
[dora] lignes lues      : 900000
[dora] lignes valides   : 900000
[dora] lignes rejetées  : 0
[dora] avertissements   : DEPLOYMENT_AFTER_EVENT=428554, ERROR_WITHOUT_ERROR_CODE=89761
[dora] incidents        : 291
[dora] jours rejoués    : 59 (31 contenus distincts sur 90 jours)
[dora] fichiers events  : 90
```

## 6. Tests

Les tests rejouent tout le pipeline en local sur un mini Data Lake corrompu
(`spark/tests/fixtures`) : une ligne par règle de rejet.

```bash
cd spark
pip install pyspark==3.5.8 pytest
PYTHONPATH=src pytest -q tests
```

## 7. Remarques

- `raw` et `reference` sont passés en lecture seule (`chmod 555`) par le script de
  chargement. Pour les supprimer volontairement : `hdfs dfs -chmod -R 755 <chemin>` d'abord.
- Les données (`datalake/`) ne sont pas versionnées : elles sont fournies par l'enseignant.
