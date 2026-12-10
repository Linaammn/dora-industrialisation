# Choix techniques

Ce document répond au tableau « choix à justifier » de l'énoncé. Le code
correspondant est dans `spark/dora_pipeline.py` ; les numéros de section du
code (1 à 8) suivent les attendus de l'énoncé.

## Ce que disent les données (exploration préalable)

| Mesure | Valeur |
|---|---|
| Période | 01/12/2025 → 28/02/2026 (90 jours) |
| Logs | 90 fichiers CSV, 10 000 lignes et 30 colonnes chacun, soit 900 000 lignes (293 Mo) |
| Référentiels | 6 fichiers de 6 à 48 lignes |

Deux conséquences guident les choix :
- **un jour de données est petit** (3,4 Mo) comparé à un bloc HDFS de 128 Mo : le
  risque principal est de créer trop de petits fichiers ;
- **les référentiels sont minuscules** : on peut les copier sur chaque machine
  plutôt que de déplacer les logs (*broadcast join*).

## 1. Schémas

Le schéma des logs est écrit à la main (`LOG_SCHEMA`) au lieu d'être deviné par
Spark (`inferSchema`). Deviner obligerait Spark à lire deux fois les données, et
le type deviné pourrait changer d'un jour à l'autre.

| Colonnes | Type |
|---|---|
| `event_ts` | TIMESTAMP (format `yyyy-MM-ddTHH:mm:ss`) |
| `event_date` | DATE |
| `event_hour`, `status_code`, `response_time_ms`, `retry_count` | INT |
| `bytes_in`, `bytes_out` | BIGINT |
| `is_sla_breach` | BOOLEAN |
| toutes les autres | STRING |

**Champs obligatoires** : `event_id`, `event_ts`, `event_date`, `app_id`,
`environment`, `status_code`, `response_time_ms`. Sans eux, on ne peut ni dater
l'événement, ni le rattacher à une application, ni le mesurer.

Seuls 3 référentiels servent au traitement (applications, équipes, SLA). Les 6
sont exposés dans Hive pour pouvoir être interrogés.

## 2. Partitionnement

| Données | Partition | Fichiers | Raison |
|---|---|---|---|
| `raw` | `year/month/day` (fourni) | 90 | organisation imposée, conservée telle quelle |
| `processed/events` | `event_date` | 90, ~0,9 Mo chacun | presque toutes les questions filtrent sur une période |
| indicateurs, incidents, rejets, résumé | aucune | 1 chacun | moins de 2 200 lignes : partitionner créerait des fichiers de quelques Ko |

**Pourquoi pas `event_date` + `app_id` ?** On obtiendrait 90 × 12 = 1 080 fichiers
d'environ 80 Ko. Sur HDFS, chaque fichier coûte de la mémoire au NameNode et
ralentit la lecture : c'est le « problème des petits fichiers ». Le filtre par
application reste rapide parce que chaque fichier journalier est trié par `app_id`.

**Vérification** : la requête `q05` montre qu'avec un filtre sur `event_date`,
Hive lit 1 partition sur 90.

## 3. Format de sortie : Parquet

- C'est un format en colonnes : une requête qui utilise 3 colonnes ne lit que ces 3 colonnes.
- Les données sont compressées : 293 Mo de CSV deviennent **76 Mo** de Parquet, alors
  qu'on a ajouté 9 colonnes.
- Le type de chaque colonne est enregistré dans le fichier.
- C'est le format par défaut de Spark, et Hive le lit directement.

ORC aurait aussi convenu (c'est le format natif de Hive). Parquet a été choisi
parce que le traitement est fait dans Spark.

## 4. Qualité

Chaque ligne reçoit un motif de rejet, ou rien si elle est valide. La première
règle vérifiée l'emporte.

| Ordre | Motif | Cas |
|---|---|---|
| 1 | `LIGNE_ILLISIBLE` | mauvais nombre de colonnes, ou valeur qui ne correspond pas au type (ex. `abc` dans `status_code`) |
| 2 | `CHAMP_OBLIGATOIRE_VIDE` | un des 7 champs obligatoires est vide |
| 3 | `VALEUR_INVALIDE` | code HTTP hors 100–599, temps de réponse négatif, environnement autre que `prod` ou `preprod` |
| 4 | `APPLICATION_INCONNUE` | `app_id` absent du référentiel des applications |

**Stockage des rejets** : `audit/rejects` (fichier Parquet), avec le
motif, les principales colonnes et la ligne brute complète quand elle était illisible.

Les données fournies ne contiennent **aucune** ligne invalide. Les règles sont donc
montrées sur un petit jeu abîmé à la main (`demo/datalake_sale`) : 8 lignes,
6 rejets, un par cas.

## 5. Performance

| Point | Choix |
|---|---|
| Nombre de partitions Spark | `spark.sql.shuffle.partitions = 24` au lieu de 200 par défaut, trop pour ~1 million de lignes |
| Nombre de fichiers | `repartition("event_date")` avant l'écriture : **1 fichier par jour** |
| Jointures | `broadcast` des référentiels : les logs ne sont pas redistribués entre machines |
| Relectures | `cache()` sur les données contrôlées, utilisées 3 fois (valides, rejets, comptage) |
| Mémoire Docker | YARN dispose de 2 Go : 1 exécuteur de 768 Mo |

Durée mesurée : environ 55 s pour 900 000 lignes avec 768 Mo de mémoire.

## 6. Audit

| Trace | Contenu |
|---|---|
| `audit/run_summary` | une ligne par exécution : identifiant, date, durée, lignes lues, valides et rejetées, rejets par motif, nombre d'incidents, nombre de fichiers produits |
| `audit/rejects` | chaque ligne rejetée, avec son motif et l'identifiant d'exécution |
| journal YARN / Spark | détail technique de l'exécution (interfaces `localhost:8088` et `localhost:18080`) |

## 7. Modèle Hive

10 tables externes :
- `raw_application_logs` sur les logs bruts (partitions `year/month/day`) ;
- 6 tables `ref_*` sur les référentiels ;
- `processed_events` (partition `event_date`), `processed_daily_app_metrics` et
  `processed_incidents` sur les résultats de Spark.

Les requêtes `q01` à `q06` couvrent la liste minimale de l'énoncé.

- **Toutes les tables sont externes** : supprimer une table ne supprime pas les fichiers.
- Une table par dossier HDFS. C'est pour cela que chaque référentiel a son propre dossier.
- `MSCK REPAIR TABLE` déclare à Hive les dossiers de partition créés par Spark ;
  il faut le relancer après chaque exécution.

## 8. Modèle HBase

**Principe** : HBase ne sert qu'aux consultations rapides par clé. Les analyses
(totaux, moyennes, comparaisons) restent dans Hive. On n'y copie donc pas les
900 000 événements, mais environ 17 000 lignes préparées par `hbase/export_hbase.py`
à partir des résultats de Spark, puis chargées avec `ImportTsv`.

| Cas d'accès | Table | RowKey | Famille | Lignes |
|---|---|---|---|---|
| retrouver un incident par son identifiant | `dora:incidents` | `incident_id` (ex. `INC-2026010717-crm-sync`) | `info` | 291 |
| dernier statut connu d'une application | `dora:app_status` | `app_id` | `statut`, 90 versions | 12 × 90 versions |
| derniers dépassements de SLA d'une application | `dora:sla_recent` | `app_id#temps_inversé#request_id` | `appel` | ~15 700 |

**RowKey** :
- `incidents` : l'identifiant est unique et c'est ce que l'on cherche, donc un `get` suffit.
- `app_status` : une ligne par application. Chaque jour ajoute une **version**
  (horodatée à la date du jour) : `get` renvoie la plus récente, et on peut
  demander les N dernières pour voir l'évolution.
- `sla_recent` : la RowKey commence par `app_id` pour pouvoir lire toutes les
  lignes d'une application avec un `scan` sur ce préfixe. Le temps inversé
  (`9999999999 - secondes`) range les appels du plus récent au plus ancien.
  `request_id` rend chaque clé unique.

**Familles** : une seule par table. Toutes les colonnes d'une ligne sont lues
ensemble, donc les séparer en plusieurs familles n'apporterait rien.

**Liens** : `info:hdfs_path` dans `incidents` pointe vers le dossier HDFS
`processed/events/event_date=...` qui contient les événements du jour de
l'incident ; ces événements sont aussi interrogeables dans Hive (`processed_events`).

**Limites** :
- Recherche par `request_id` non retenue : il faudrait une table avec les
  900 000 événements, ce qui revient à tout copier. On passe plutôt par Hive en
  filtrant sur la partition (le `request_id` contient la date, ex. `req-20260115-...`).
- Les tables sont rechargées en entier à chaque fois ; un vrai système les
  mettrait à jour au fil de l'eau.
- `sla_recent` ne couvre que les 7 derniers jours de données.
- Toutes les RowKey de `sla_recent` d'une même application se suivent : avec
  beaucoup plus de données, une application très active concentrerait la charge
  sur un seul serveur (point chaud).

## 9. Limites

- Chaque exécution retraite les 90 jours. C'est simple et rapide ici, mais il
  faudrait traiter jour par jour avec beaucoup plus de données.
- Les seuils d'incident sont fixes (calibrés sur les données, environ 1 % des
  heures retenues). Un vrai système comparerait chaque application à son propre historique.
- Les données sont synthétiques : voir `analyse_resultats.md`.
