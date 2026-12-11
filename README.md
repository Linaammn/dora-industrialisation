# Projet DORA – Chaîne Big Data sur les logs de NovaBank

Projet **Big Data Framework** (EFREI, M1 BDML).
Groupe : Adèle CUISENIER, Anis DALY, Lina MIMOUNI

## 1. Contexte

**NovaBank** est une banque fictive. Comme toutes les banques européennes, elle doit
respecter le règlement **DORA** (UE 2022/2554), qui l'oblige à conserver les journaux
techniques de ses applications et à pouvoir les analyser en cas d'audit ou d'incident.

NovaBank fait tourner **12 applications** (paiement, connexion, détection de fraude…)
gérées par **6 équipes**. Chaque fois qu'une application reçoit une demande, elle écrit
une ligne dans un journal : c'est un **log**.

Ce projet construit une chaîne qui :
1. stocke ces logs dans **HDFS** ;
2. les vérifie, les complète et en tire des indicateurs avec **Spark** ;
3. permet de les interroger en SQL avec **Hive** ;
4. donne un accès instantané à quelques informations précises avec **HBase**.

Elle répond à des questions comme : quelles applications tombent le plus en panne ?
lesquelles sont trop lentes ? quelle équipe est concernée ?

## 2. Les données de départ

Les données sont fournies dans un dossier `datalake/` (non inclus dans ce dépôt) :

| Dossier | Contenu |
|---|---|
| `raw/application_logs/year=…/month=…/day=…/` | 90 fichiers CSV, un par jour du 01/12/2025 au 28/02/2026, de 10 000 lignes chacun (900 000 logs au total) |
| `reference/` | 6 petits fichiers de description : applications, équipes, budgets, SLA, services, déploiements |

Une ligne de log contient 30 colonnes, notamment :
- **quand** : `event_ts`, `event_date` ;
- **quelle application et quelle équipe** : `app_id`, `team_id` ;
- **le résultat** : `status_code` (code HTTP : 2xx = succès, 4xx = demande incorrecte, 5xx = panne) et `response_time_ms` (temps de réponse).

Les référentiels se relient aux logs par des identifiants communs (`app_id`, `team_id`).
Par exemple, `sla_contracts` indique pour chaque application le temps de réponse maximal
promis (`sla_ms`) : c'est ce qui permet de savoir si un appel est trop lent.

## 3. Comment fonctionne la chaîne

```text
 datalake/ fourni
       │  copie
       ▼
 HDFS  /user/hadoop/datalake/
   ├── raw/          logs bruts (jamais modifiés)
   ├── reference/    référentiels
   │        │
   │        ▼  Spark : spark/dora_pipeline.py
   ├── processed/    logs vérifiés et enrichis + indicateurs + incidents
   └── audit/        lignes rejetées + résumé de chaque exécution
            │
            ├──▶ Hive : tables qui pointent vers ces dossiers → requêtes SQL (hive/queries/)
            └──▶ HBase : 3 petites tables pour des consultations rapides (hbase/)
```

### HDFS : le stockage

Les données sont rangées en 4 zones. `raw` et `reference` contiennent ce qui a été reçu,
en lecture seule. `processed` et `audit` contiennent ce que Spark produit. On ne
mélange jamais les deux : si un traitement se trompe, on le relance, et les données
d'origine sont toujours intactes.

### Spark : le traitement

Le programme `spark/dora_pipeline.py` :
1. **lit** les 90 fichiers de logs et 3 référentiels (applications, équipes, SLA) ;
2. **type** chaque colonne grâce à un schéma écrit à la main (texte, nombre, date…) ;
3. **complète** chaque log avec le nom de l'application, sa criticité, son équipe et son SLA ;
4. **écarte les lignes invalides** selon 4 règles (ligne illisible, champ obligatoire vide,
   valeur impossible, application inconnue) et les range dans `audit/rejects` avec leur motif ;
5. **enregistre** les logs valides en **Parquet**, avec un dossier et un fichier par jour ;
6. **calcule des indicateurs** par jour et par application : nombre d'appels, de pannes,
   d'appels trop lents, temps moyen, disponibilité ;
7. **repère les incidents** : les heures où une application a eu au moins 25 % de pannes
   ou 55 % d'appels trop lents ;
8. **note un résumé** de l'exécution (lignes lues, valides, rejetées, incidents, durée)
   dans `audit/run_summary`.

### Hive : l'interrogation en SQL

Hive crée des **tables externes** : elles décrivent les fichiers de HDFS sans les
déplacer, et les supprimer n'efface pas les données.

| Table | Contenu |
|---|---|
| `raw_application_logs` | logs bruts, une partition par jour (`year/month/day`) |
| `ref_*` (6 tables) | les référentiels |
| `processed_events` | logs valides et enrichis, une partition par jour (`event_date`) |
| `processed_daily_app_metrics` | indicateurs par jour et par application |
| `processed_incidents` | incidents détectés |

| Requête | Question |
|---|---|
| `q01` | combien d'événements par jour ? |
| `q02` | quelles applications ont le plus d'erreurs ? |
| `q03` | quelles applications dépassent le plus leur SLA ? |
| `q04` | quels sont les indicateurs de chaque équipe ? |
| `q05` | combien de partitions Hive lit-il avec ou sans filtre sur la date ? |
| `q06` | les partitions Hive correspondent-elles aux dossiers HDFS ? |

### HBase : les consultations rapides

HBase retrouve instantanément une ligne grâce à sa clé (la **RowKey**). On n'y
copie pas les 900 000 logs, seulement environ 17 000 lignes utiles :

| Table | Question | RowKey |
|---|---|---|
| `dora:incidents` | retrouver un incident par son identifiant | `INC-2026010717-crm-sync` |
| `dora:app_status` | dernier statut connu d'une application (90 versions, une par jour) | `payment-api` |
| `dora:sla_recent` | derniers dépassements de SLA d'une application (7 derniers jours) | `payment-api#<temps inversé>#<request_id>` |

Le détail est dans [`hbase/README.md`](hbase/README.md).

## 4. Les principaux choix

- **Un dossier par jour** pour les logs traités : une requête sur une journée ne lit
  qu'un dossier sur 90. On n'a pas découpé aussi par application, ce qui aurait créé
  1 080 fichiers minuscules, mal supportés par HDFS.
- **Parquet** : format compressé et rangé par colonne. 293 Mo de CSV deviennent 76 Mo.
- **Un fichier par jour** et des réglages Spark adaptés au volume (environ 55 s pour
  900 000 lignes).

Le détail et les justifications sont dans [`docs/choix_techniques.md`](docs/choix_techniques.md).

## 5. Les résultats

```text
[dora] lignes lues     : 900000
[dora] lignes valides  : 900000
[dora] lignes rejetées : 0
[dora] incidents       : 291
[dora] fichiers events : 90
```

- Environ **8 % de pannes** (5xx) et **30 % d'appels trop lents**, pour toutes les applications.
- L'objectif de disponibilité (99 % ou 99,5 %) n'est jamais atteint.
- Les données sont synthétiques. Seules **31 journées sont différentes** sur 90 (les autres
  sont des copies), et près de la moitié des logs citent une version installée après eux.

L'analyse complète est dans [`docs/analyse_resultats.md`](docs/analyse_resultats.md).

## 6. Organisation du dépôt

```text
dora-industrialisation/
├── spark/dora_pipeline.py     le programme Spark
├── hive/
│   ├── ddl/                   création de la base et des tables (5 fichiers, dans l'ordre)
│   ├── queries/               les 6 requêtes
│   └── resultats/             les résultats des requêtes
├── hbase/                     préparation, création et consultation des tables HBase
├── demo/datalake_sale/        8 lignes de logs abîmées, pour montrer les rejets
├── cluster/                   lancement sur le cluster de l'école (lancer_cluster.sh)
└── docs/                      choix techniques et analyse des résultats
```

## 7. Lancer le projet (Docker)

Le projet tourne dans le conteneur `tp-hadoop` du TP01. On suppose que le dépôt du
professeur (`big-data`) est cloné à côté de ce projet.

Il y a deux types de commandes :
- les commandes **ordinateur** se tapent dans le terminal de votre ordinateur ;
- les commandes **conteneur** se tapent après être entré dans le conteneur (invite `hadoop@tp-hadoop`).

Les commandes conteneur sont identiques sur tous les ordinateurs. Les commandes
ordinateur sont écrites pour un terminal de type bash :
- **Mac et Linux** : le terminal habituel (sous Linux, il faut parfois ajouter `sudo` devant `docker`) ;
- **Windows** : utiliser **Git Bash** (installé avec Git) ou **WSL**, et non PowerShell.

Prérequis : Docker Desktop, avec environ 4 Go de mémoire et 15 Go d'espace disque libres.

**1. Démarrer le conteneur (ordinateur)**, puis attendre environ 3 minutes :
```bash
cd ../big-data/tp/01-big-data-hadoop && docker compose up -d && cd -
```

**2. Copier le projet et les données dans le conteneur (ordinateur)** :
```bash
docker exec tp-hadoop rm -rf /home/hadoop/dora-industrialisation
docker cp . tp-hadoop:/home/hadoop/dora-industrialisation
docker cp ../big-data/tp/08-dora-industrialisation/datalake tp-hadoop:/tmp/datalake
docker exec -u root tp-hadoop chown -R hadoop:hadoop /home/hadoop/dora-industrialisation /tmp/datalake
```
La copie de `datalake` n'est utile que la première fois. Ensuite, on entre dans le conteneur :
```bash
docker exec -it --user hadoop tp-hadoop bash
cd ~/dora-industrialisation
```

**3. Charger les données dans HDFS (conteneur, une seule fois)** :
```bash
hdfs dfs -mkdir -p /user/hadoop/datalake/processed /user/hadoop/datalake/audit
hdfs dfs -put /tmp/datalake/raw /tmp/datalake/reference /user/hadoop/datalake/
hdfs dfs -chmod -R 555 /user/hadoop/datalake/raw /user/hadoop/datalake/reference
rm -rf /tmp/datalake
```
`chmod 555` met les données brutes en lecture seule.

**4. Lancer Spark (conteneur, environ 1 min)** :
```bash
spark-submit --master yarn --num-executors 1 --executor-memory 768m --driver-memory 768m \
  spark/dora_pipeline.py /user/hadoop/datalake 2>&1 | grep '\[dora\]'
```

**5. Créer les tables Hive (conteneur)** :
```bash
for f in hive/ddl/*.sql; do
  beeline -u 'jdbc:hive2://localhost:10000/default;auth=noSasl' -n hadoop -f "$f"
done
```
Après chaque nouvelle exécution de Spark, relancer au moins `hive/ddl/05_partitions.sql`.

**6. Lancer les requêtes (conteneur, environ 5 min)** :
```bash
for f in hive/queries/*.sql; do
  beeline -u 'jdbc:hive2://localhost:10000/default;auth=noSasl' -n hadoop --silent=true \
    -f "$f" | tee "hive/resultats/$(basename "$f" .sql).txt"
done
```
Pour récupérer les résultats sur l'ordinateur (commande ordinateur) :
`docker cp tp-hadoop:/home/hadoop/dora-industrialisation/hive/resultats/. hive/resultats/`

**7. Charger HBase (conteneur)** :
```bash
# préparer les 3 fichiers CSV à partir des résultats de Spark
spark-submit --master yarn --num-executors 1 --executor-memory 768m --driver-memory 768m \
  hbase/export_hbase.py /user/hadoop/datalake 2>&1 | grep '\[hbase\]'

# créer le namespace et les tables
hbase shell -n hbase/01_creer_tables.hbase

# charger chaque CSV dans sa table (la 1re colonne est la RowKey)
D=/user/hadoop/datalake/processed/hbase
hbase org.apache.hadoop.hbase.mapreduce.ImportTsv -Dimporttsv.separator=, \
  -Dimporttsv.columns=HBASE_ROW_KEY,info:app_id,info:equipe,info:gravite,info:declencheur,info:heure,info:nb_appels,info:taux_erreur,info:taux_hors_sla,info:hdfs_path \
  dora:incidents $D/incidents
hbase org.apache.hadoop.hbase.mapreduce.ImportTsv -Dimporttsv.separator=, \
  -Dimporttsv.columns=HBASE_ROW_KEY,HBASE_TS_KEY,statut:date,statut:nb_appels,statut:taux_erreur,statut:taux_hors_sla,statut:disponibilite,statut:p95_ms \
  dora:app_status $D/app_status
hbase org.apache.hadoop.hbase.mapreduce.ImportTsv -Dimporttsv.separator=, \
  -Dimporttsv.columns=HBASE_ROW_KEY,appel:heure,appel:status_code,appel:temps_reponse_ms,appel:sla_ms,appel:equipe \
  dora:sla_recent $D/sla_recent
```
Dans `app_status`, `HBASE_TS_KEY` indique que la 2e colonne est la date de la version.

**8. Consulter HBase (conteneur)** :
```bash
hbase shell -n hbase/02_requetes.hbase | tee hbase/resultats.txt
```
Les résultats sont aussi enregistrés dans `hbase/resultats.txt`.

**Montrer les rejets (conteneur)** : voir [`demo/README.md`](demo/README.md).

**Repartir de zéro (conteneur)**, sans toucher aux données brutes :
```bash
hbase shell -n <<'FIN'
disable 'dora:incidents'
drop 'dora:incidents'
disable 'dora:app_status'
drop 'dora:app_status'
disable 'dora:sla_recent'
drop 'dora:sla_recent'
drop_namespace 'dora'
FIN
beeline -u 'jdbc:hive2://localhost:10000/default;auth=noSasl' -n hadoop -e 'DROP DATABASE IF EXISTS dora CASCADE;'
hdfs dfs -rm -r -f '/user/hadoop/datalake/processed/*' '/user/hadoop/datalake/audit/*'
```

## 8. Lancer le projet sur le cluster de l'école

Le projet tourne aussi sur le cluster Hadoop du cours (gateway `efrei.big-data-ing.fr`),
avec un seul script qui adapte les chemins HDFS, la base Hive et le namespace HBase
au compte connecté :

```bash
ssh -i ~/.ssh/m2-hadoop-student <compte>@efrei.big-data-ing.fr
git clone <url de ce dépôt> && cd dora-industrialisation
bash cluster/lancer_cluster.sh donnees   # une seule fois
bash cluster/lancer_cluster.sh tout      # Spark, Hive, requêtes, HBase
```

Le détail (différences avec Docker, interfaces web, démonstration) est dans
[`cluster/README.md`](cluster/README.md).
