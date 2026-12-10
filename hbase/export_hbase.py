"""
Prépare les données à charger dans HBase.

Lit les résultats déjà produits par spark/dora_pipeline.py et écrit 3 fichiers
CSV dans HDFS (processed/hbase/...). La 1re colonne de chaque CSV est la RowKey.
Les CSV sont ensuite chargés dans HBase avec ImportTsv (voir le README).

Lancement :
    spark-submit --master yarn hbase/export_hbase.py /user/hadoop/datalake
"""

import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BASE = sys.argv[1] if len(sys.argv) > 1 else "/user/hadoop/datalake"

spark = (SparkSession.builder.appName("dora-export-hbase")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())


def ecrire(df, nom):
    """Écrit un petit CSV (un seul fichier, sans en-tête) dans processed/hbase/<nom>."""
    df.coalesce(1).write.mode("overwrite").csv(f"{BASE}/processed/hbase/{nom}")
    print(f"[hbase] {nom} : {spark.read.csv(f'{BASE}/processed/hbase/{nom}').count()} lignes")


# 1. Incidents : RowKey = identifiant de l'incident (ex. INC-2026010717-crm-sync)
incidents = spark.read.parquet(f"{BASE}/processed/incidents")
ecrire(incidents.select(
    "incident_id",
    "app_id", "team_name", "severity", "trigger_rule",
    F.date_format("window_start", "yyyy-MM-dd HH:mm").alias("heure"),
    "event_count", "server_error_rate", "sla_breach_rate",
    # lien vers le dossier HDFS qui contient les événements de ce jour-là
    F.concat(F.lit(f"{BASE}/processed/events/event_date="), F.col("event_date").cast("string")),
), "incidents")

# 2. Statut des applications en production : RowKey = app_id.
#    Une ligne par jour ; la 2e colonne est l'horodatage de la version
#    (minuit du jour, en millisecondes). HBase garde ainsi une version par jour
#    et renvoie la plus récente par défaut.
metriques = (spark.read.parquet(f"{BASE}/processed/daily_app_metrics")
             .filter(F.col("environment") == "prod"))
ecrire(metriques.select(
    "app_id",
    (F.unix_timestamp(F.col("event_date").cast("timestamp")) * 1000),
    F.col("event_date").cast("string"),
    "event_count", "server_error_rate", "sla_breach_rate",
    "availability_pct", "p95_response_time_ms",
), "app_status")

# 3. Dépassements de SLA des 7 derniers jours, en production.
#    RowKey = app_id#temps_inversé#request_id
#    temps_inversé = 9999999999 - secondes depuis 1970 : plus l'appel est
#    récent, plus le nombre est petit, donc les appels récents sont rangés en premier.
events = spark.read.parquet(f"{BASE}/processed/events")
dernier_jour = events.agg(F.max("event_date")).first()[0]
recents = events.filter(
    (F.col("event_date") >= F.date_sub(F.lit(dernier_jour), 6))
    & (F.col("environment") == "prod")
    & F.col("sla_breach")
)
temps_inverse = (F.lit(9999999999) - F.unix_timestamp("event_ts")).cast("string")
ecrire(recents.select(
    F.concat_ws("#", "app_id", temps_inverse, "request_id"),
    F.date_format("event_ts", "yyyy-MM-dd HH:mm:ss"),
    "status_code", "response_time_ms", "sla_ms", "team_name",
), "sla_recent")

spark.stop()
