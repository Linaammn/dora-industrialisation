# Choix techniques

Ce document répond aux décisions demandées par l'énoncé : schémas,
partitionnement, format, qualité, performance et audit. Chaque choix est
justifié par les caractéristiques du jeu de données.

## 1. Ce que disent les données

| Mesure | Jeu Docker |
|---|---|
| Période | 01/12/2025 → 28/02/2026 (90 jours) |
| Volume | 10 000 événements/jour, 900 000 au total, 30 colonnes |
| Taille brute | 3,4 Mo de CSV par jour, 293 Mo au total |
| Référentiels | 6 fichiers, de 6 à 48 lignes |
| Applications / équipes | 12 / 6 |

Deux conséquences guident tout le reste :

1. **Le volume par jour est petit** comparé à un bloc HDFS (128 Mo). Le risque
   principal n'est pas de manquer de parallélisme, mais de créer **trop de petits
   fichiers**, qui encombrent la mémoire du NameNode et ralentissent les lectures.
2. **Les référentiels sont minuscules** : ils peuvent être copiés sur chaque
   exécuteur (*broadcast join*), ce qui évite de redistribuer les 900 000 logs sur le réseau.

## 2. Zones HDFS

| Zone | Écrite par | Règle |
|---|---|---|
| `raw` | enseignant (chargement initial) | jamais modifiée : `chmod 555` après chargement |
| `reference` | enseignant | jamais modifiée : `chmod 555` |
| `processed` | Spark | réécrite par le pipeline |
| `audit` | Spark | rejets réécrits par date ; historiques en ajout |

La protection de `raw` n'est pas seulement une consigne : les droits HDFS
empêchent physiquement un job d'y écrire.

## 3. Schémas

**Logs bruts.** Toutes les colonnes sont lues en `STRING` avec un schéma
explicite, et non avec `inferSchema`. Si on laissait Spark deviner les types,
une valeur invalide (`"abc"` dans `status_code`) deviendrait silencieusement
`NULL` et on ne saurait plus pourquoi. Le pipeline convertit ensuite chaque
colonne lui-même (`transforms.add_typed_columns`) : si la valeur brute est
non vide mais que la conversion échoue, la ligne est rejetée avec le motif
`INVALID_TYPE` et le nom de la colonne.

| Colonne | Type cible | Obligatoire |
|---|---|---|
| `event_id`, `request_id`, `app_id`, `environment` | STRING | oui |
| `event_ts` | TIMESTAMP (format `yyyy-MM-ddTHH:mm:ss`) | oui |
| `status_code`, `response_time_ms` | INT | oui |
| `event_hour`, `retry_count` | INT | non |
| `bytes_in`, `bytes_out` | BIGINT | non |
| `is_sla_breach` | BOOLEAN | non |
| autres colonnes | STRING | non |

Sans les champs obligatoires, un événement ne peut être ni daté, ni rattaché à
une application, ni mesuré : il est inexploitable.

**Référentiels.** Ils sont lus directement avec leur type cible
(`schemas.py`), car ils sont petits et maîtrisés.

**Sorties.** Le schéma de `processed_events` est fixé par la fonction
`transforms.processed_event_columns()`, dans le même ordre que le DDL Hive.

## 4. Partitionnement

| Dataset | Partition | Fichiers | Justification |
|---|---|---|---|
| `raw` | `year/month/day` (fourni) | 90 | organisation imposée, conservée |
| `processed/events` | `event_date` | **90 × ~0,9 Mo** | filtre principal = la date |
| `audit/rejects` | `source_date` | 1 par jour avec rejets | même logique, rejets rattachés au fichier d'origine |
| tables d'indicateurs, incidents, audit | aucune | 1 chacune | 6 à 2 160 lignes : partitionner créerait des fichiers de quelques Ko |

**Pourquoi pas `event_date` + `app_id`, comme dans l'exemple du TP05 ?**
Cela donnerait 90 × 12 = 1 080 dossiers d'environ 80 Ko. Le filtre par
application reste rapide sans partition, pour deux raisons :

- chaque fichier journalier est **trié par `app_id` puis `event_ts`** ;
- Parquet stocke le minimum et le maximum de chaque colonne par bloc, ce qui
  permet de sauter les blocs qui ne contiennent pas l'application cherchée.

**Pourquoi pas `year/month` ?** Seulement 3 partitions de ~25 Mo : une requête
sur une journée devrait lire tout le mois.

**Sur le cluster** (50 000 événements/jour), un fichier journalier ferait
environ 4,5 Mo : la même décision reste valable.

## 5. Format de sortie : Parquet + Snappy

- Format en colonnes : une requête qui lit 3 colonnes sur 54 ne lit que ces 3 colonnes.
- 293 Mo de CSV deviennent **77 Mo de Parquet**, alors que le Parquet contient
  bien plus de colonnes (55 contre 30, grâce à l'enrichissement).
- Format natif de Spark et lu nativement par Hive 4 (`STORED AS PARQUET`).
- Snappy compresse moins que gzip, mais décompresse beaucoup plus vite : un bon
  compromis pour des données relues souvent.

ORC aurait été un choix équivalent (format natif de Hive). Parquet a été retenu
parce que tout le traitement est fait dans Spark.

## 6. Qualité

Deux niveaux de règles (`spark/src/dora_pipeline/quality.py`).

**Règles bloquantes** : la ligne est écrite dans `audit/rejects` avec ses valeurs
brutes, son motif et la colonne en cause. Elle n'entre dans aucun indicateur.
Si une ligne enfreint plusieurs règles, seule la première de la liste est retenue.

| Ordre | Motif | Cas |
|---|---|---|
| 1 | `MALFORMED_LINE` | ligne CSV avec un mauvais nombre de colonnes |
| 2 | `MISSING_MANDATORY_FIELD` | champ obligatoire vide |
| 3 | `INVALID_TIMESTAMP` | `event_ts` illisible |
| 4 | `INVALID_TYPE` | valeur non convertible (entier, booléen) |
| 5 | `OUT_OF_RANGE` | code HTTP hors 100–599, durée, octets ou retries négatifs |
| 6 | `INVALID_ENVIRONMENT` | environnement autre que `prod` / `preprod` |
| 7 | `DATE_PARTITION_MISMATCH` | l'événement n'est pas daté du jour du dossier qui le contient |
| 8 | `UNKNOWN_APP_ID` | application absente du référentiel |
| 9 | `DUPLICATE_EVENT_ID` | `event_id` déjà vu (on garde la 1ʳᵉ occurrence) |

**Avertissements** : la ligne est conservée, car l'événement a bien eu lieu,
mais elle est étiquetée dans `quality_flags`. On peut ainsi mesurer l'anomalie
sans perdre de données.

| Règle | Résultat sur le jeu Docker |
|---|---|
| `DEPLOYMENT_AFTER_EVENT` | **428 554** (47,6 %) |
| `ERROR_WITHOUT_ERROR_CODE` | **89 761** |
| `UNKNOWN_DEPLOYMENT`, `BUILD_VERSION_MISMATCH`, `TEAM_MISMATCH`, `SLA_FLAG_INCONSISTENT`, `SEVERITY_INCONSISTENT`, `EVENT_HOUR_MISMATCH` | 0 |

**Contrôle global** : `REPLAYED_DAY_CONTENT` calcule une empreinte de chaque
journée sans les identifiants ni la date, et repère les journées identiques
(voir l'analyse). Ce contrôle ne peut pas se faire ligne par ligne, d'où la
table dédiée `audit_replayed_days`.

**Vérification des règles.** Le jeu fourni ne contient aucune ligne invalide.
Les règles sont donc testées sur un jeu volontairement corrompu
(`spark/tests/fixtures`), avec une ligne par motif : en test automatique
(`pytest`) et en démonstration sur HDFS (`scripts/30_demo_rejets.sh`).

## 7. Performance

| Problème | Réponse |
|---|---|
| 200 partitions Spark par défaut après un shuffle, pour seulement 900 000 lignes | `spark.sql.shuffle.partitions=24` + Adaptive Query Execution, qui fusionne les partitions trop petites |
| Un fichier par tâche et par partition (petits fichiers) | `repartition(event_date)` avant l'écriture : **1 fichier par jour** |
| Relire les 90 jours pour en retraiter un | filtre sur les colonnes de partition (`year/month/day`) : seuls les dossiers concernés sont lus |
| Réécrire tout `processed` pour une journée | `partitionOverwriteMode=dynamic` : seule la date traitée est remplacée (testé : 10 000 lignes relues, 90 dossiers conservés) |
| Jointures avec les référentiels | `broadcast` : aucun shuffle des logs |
| CSV parsé plusieurs fois (valides, rejets, comptages) | `persist(MEMORY_AND_DISK)` du DataFrame contrôlé |
| Seulement 2 Go de mémoire pour YARN dans Docker | 1 exécuteur de 768 Mo (testé en local avec 768 Mo : 111 s) |

Étape la plus coûteuse : la détection des doublons, qui impose un shuffle sur `event_id`.

## 8. Audit

Chaque exécution reçoit un `run_id` (horodatage + suffixe aléatoire) et laisse :

| Trace | Usage |
|---|---|
| `audit/runs/run_id=<id>/run_summary.json` | rapport lisible : paramètres, volumes, rejets par motif, avertissements, nombre de fichiers produits, chemins de sortie, id de l'application YARN |
| `audit/run_summary` (table Hive) | historique de toutes les exécutions |
| `audit/quality_checks` (table Hive) | résultat de chaque règle à chaque exécution |
| colonnes `run_id` et `source_file` dans `processed_events` | chaque événement indique quel fichier brut et quelle exécution l'ont produit |
| `evidence_path` dans `processed_incidents` | lien de l'incident vers le dossier HDFS de ses événements |

En cas d'échec, un rapport `status: FAILED`, avec l'erreur rencontrée, est quand
même écrit, et le script renvoie un code d'erreur.

## 9. Modèle Hive

- **Toutes les tables sont externes** : un `DROP TABLE` ne supprime jamais les données.
- Une table par dossier HDFS. C'est pour cela que chaque référentiel est rangé dans son propre dossier.
- Les partitions sont enregistrées par `MSCK REPAIR TABLE`, à relancer après chaque exécution Spark qui crée une nouvelle date.
- La base s'appelle `dora_<utilisateur>`, ce qui évite les collisions entre étudiants sur le cluster.
- Les tables `raw` déclarent leurs vrais types, mais Hive met `NULL` sans prévenir sur une valeur invalide. C'est pourquoi le contrôle qualité est fait dans Spark.

## 10. Limites connues

- **Données synthétiques** : taux d'erreur et de dépassement de SLA uniformes,
  donc peu de différences entre applications (voir l'analyse).
- **Seuils d'incident fixes** (25 % de 5xx ou 55 % hors SLA par heure), calibrés
  sur la distribution observée. Un vrai système comparerait chaque application
  à son propre historique.
- Les **indicateurs** sont recalculés sur toutes les dates à chaque exécution.
  C'est rapide ici (900 000 lignes), mais il faudrait passer en incrémental à plus grande échelle.
- **`DUPLICATE_EVENT_ID`** ne détecte les doublons qu'à l'intérieur des dates
  traitées par une exécution.
- **Timestamps** : le pipeline travaille en UTC (`spark.sql.session.timeZone`),
  et le conteneur Docker est aussi en UTC. Sur un cluster dans un autre fuseau,
  Hive pourrait afficher les heures décalées.
