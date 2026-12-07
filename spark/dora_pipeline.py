"""
Pipeline Spark du projet DORA (NovaBank) - version simple, en un seul fichier.

Lancement (voir le README) :
    spark-submit --master yarn spark/dora_pipeline.py /user/hadoop/datalake

Le programme suit les 8 attendus de l'énoncé, dans l'ordre :
    1. lecture des logs partitionnés et des référentiels
    2. typage explicite des colonnes
    3. gestion des lignes invalides
    4. enrichissement des logs avec les référentiels
    5. écriture des résultats dans un format colonne (Parquet)
    6. calcul d'indicateurs opérationnels
    7. détection d'incidents à investiguer
    8. production d'un résumé d'exécution
"""

import sys
import time
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType, DateType, DoubleType, IntegerType, LongType,
    StringType, StructField, StructType, TimestampType,
)

# Racine du Data Lake dans HDFS, passée en argument (défaut : Docker).
BASE = sys.argv[1] if len(sys.argv) > 1 else "/user/hadoop/datalake"


# =============================================================================
# 2. TYPAGE EXPLICITE
# On décrit nous-mêmes le type de chaque colonne au lieu de laisser Spark
# deviner (inferSchema). Une valeur qui ne correspond pas au type attendu
# (ex. "abc" dans status_code) ne fait pas planter le job : la ligne entière
# est recopiée dans la colonne spéciale _corrupt_record, puis rejetée.
# =============================================================================

LOG_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("event_ts", TimestampType()),
    StructField("event_date", DateType()),
    StructField("event_hour", IntegerType()),
    StructField("app_id", StringType()),
    StructField("team_id", StringType()),
    StructField("service_name", StringType()),
    StructField("environment", StringType()),
    StructField("region", StringType()),
    StructField("endpoint", StringType()),
    StructField("event_type", StringType()),
    StructField("severity", StringType()),
    StructField("status_code", IntegerType()),
    StructField("response_time_ms", IntegerType()),
    StructField("bytes_in", LongType()),
    StructField("bytes_out", LongType()),
    StructField("request_id", StringType()),
    StructField("trace_id", StringType()),
    StructField("session_id", StringType()),
    StructField("user_type", StringType()),
    StructField("channel", StringType()),
    StructField("dependency", StringType()),
    StructField("deployment_id", StringType()),
    StructField("build_version", StringType()),
    StructField("host", StringType()),
    StructField("pod_name", StringType()),
    StructField("retry_count", IntegerType()),
    StructField("error_code", StringType()),
    StructField("is_sla_breach", BooleanType()),
    StructField("message", StringType()),
    StructField("_corrupt_record", StringType()),   # ligne brute si illisible
])

# Sans ces champs, un événement ne peut être ni daté, ni rattaché à une
# application, ni mesuré : il est rejeté.
CHAMPS_OBLIGATOIRES = ["event_id", "event_ts", "event_date", "app_id",
                       "environment", "status_code", "response_time_ms"]

APPLICATIONS_SCHEMA = StructType([
    StructField("app_id", StringType()), StructField("app_name", StringType()),
    StructField("owner_team_id", StringType()), StructField("criticality", StringType()),
    StructField("runtime", StringType()), StructField("tier", StringType()),
    StructField("primary_region", StringType()),
])
TEAMS_SCHEMA = StructType([
    StructField("team_id", StringType()), StructField("team_name", StringType()),
    StructField("domain", StringType()), StructField("location", StringType()),
])
SLA_SCHEMA = StructType([
    StructField("app_id", StringType()), StructField("sla_ms", IntegerType()),
    StructField("availability_target", DoubleType()),
    StructField("rto_minutes", IntegerType()), StructField("rpo_minutes", IntegerType()),
])

# Seuils de détection d'incident (fenêtre d'une heure, production).
INCIDENT_MIN_APPELS = 15        # en dessous, un pourcentage n'est pas significatif
INCIDENT_TAUX_ERREUR = 0.25     # >= 25 % d'erreurs serveur (5xx)
INCIDENT_TAUX_HORS_SLA = 0.55   # >= 55 % d'appels plus lents que le SLA


def main():
    debut = time.time()
    run_id = datetime.now().strftime("%Y%m%d_%H%M%S")

    spark = (
        SparkSession.builder
        .appName("dora-pipeline")
        # PERFORMANCE : 200 partitions par défaut après un regroupement,
        # c'est beaucoup trop pour ~1 million de lignes. 24 suffisent.
        .config("spark.sql.shuffle.partitions", "24")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    print(f"[dora] run_id={run_id} base={BASE}")

    # =========================================================================
    # 1. LECTURE DES LOGS PARTITIONNÉS ET DES RÉFÉRENTIELS
    # On donne le dossier racine : Spark parcourt les sous-dossiers
    # year=/month=/day= tout seul. Ces colonnes de dossier ne servent pas ici,
    # la date est déjà dans event_date : on les retire.
    # =========================================================================
    logs = (
        spark.read
        .option("header", True)
        .option("mode", "PERMISSIVE")                    # ne pas planter sur une ligne invalide
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ss")
        .schema(LOG_SCHEMA)
        .csv(f"{BASE}/raw/application_logs")
        .drop("year", "month", "day")
    )

    def lire_referentiel(nom, schema):
        return spark.read.option("header", True).schema(schema).csv(f"{BASE}/reference/{nom}")

    applications = lire_referentiel("applications", APPLICATIONS_SCHEMA)
    teams = lire_referentiel("teams", TEAMS_SCHEMA)
    sla = lire_referentiel("sla_contracts", SLA_SCHEMA)

    # =========================================================================
    # 4. ENRICHISSEMENT (fait avant le contrôle qualité, car la règle
    #    « application inconnue » a besoin du référentiel)
    # Jointures LEFT : un log dont l'application est inconnue n'est pas perdu,
    # il est gardé puis rejeté avec un motif.
    # F.broadcast : les référentiels font 6 à 12 lignes, Spark les copie sur
    # chaque machine au lieu de redistribuer les 900 000 logs.
    # =========================================================================
    enrichis = (
        logs
        .join(F.broadcast(applications.select("app_id", "app_name", "criticality", "tier")),
              on="app_id", how="left")
        .join(F.broadcast(teams.select("team_id", "team_name")), on="team_id", how="left")
        .join(F.broadcast(sla.select("app_id", "sla_ms", "availability_target")),
              on="app_id", how="left")
        # Colonnes calculées à partir des données enrichies
        .withColumn("is_server_error", F.col("status_code") >= 500)          # panne (5xx)
        .withColumn("is_client_error", F.col("status_code").between(400, 499))
        .withColumn("sla_breach", F.col("response_time_ms") > F.col("sla_ms"))  # plus lent que promis
    )

    # =========================================================================
    # 3. GESTION DES LIGNES INVALIDES
    # Chaque ligne reçoit un motif de rejet, ou rien si elle est valide.
    # La première règle vérifiée l'emporte.
    # =========================================================================
    champ_vide = F.lit(False)
    for colonne in CHAMPS_OBLIGATOIRES:
        champ_vide = champ_vide | F.col(colonne).isNull()

    valeur_invalide = (
        ~F.col("status_code").between(100, 599)
        | (F.col("response_time_ms") < 0)
        | ~F.col("environment").isin("prod", "preprod")
    )

    controles = enrichis.withColumn(
        "rejection_reason",
        F.when(F.col("_corrupt_record").isNotNull(), "LIGNE_ILLISIBLE")
         .when(champ_vide, "CHAMP_OBLIGATOIRE_VIDE")
         .when(valeur_invalide, "VALEUR_INVALIDE")
         .when(F.col("app_name").isNull(), "APPLICATION_INCONNUE"),
    )
    # On garde le résultat en mémoire : il sert 3 fois (valides, rejets,
    # comptages). Sans cache, Spark relirait les 90 CSV à chaque fois.
    controles.cache()

    valides = controles.filter(F.col("rejection_reason").isNull()).drop("_corrupt_record", "rejection_reason")
    rejets = controles.filter(F.col("rejection_reason").isNotNull())

    # Les rejets sont conservés avec leur motif et la ligne brute.
    (rejets
     .select("rejection_reason", "event_id", "event_date", "app_id", "environment",
             "status_code", "response_time_ms", F.col("_corrupt_record").alias("raw_line"))
     .withColumn("run_id", F.lit(run_id))
     .coalesce(1)
     .write.mode("overwrite").parquet(f"{BASE}/audit/rejects"))

    # =========================================================================
    # 5. ÉCRITURE EN PARQUET, PARTITIONNÉE PAR DATE
    # - partitionBy("event_date") : 1 dossier par jour -> une requête sur un
    #   jour ne lit qu'un dossier.
    # - repartition("event_date") avant l'écriture : toutes les lignes d'un
    #   même jour sont traitées par la même tâche -> 1 seul fichier par jour
    #   (90 fichiers au lieu de centaines de petits fichiers).
    # =========================================================================
    (valides
     .repartition("event_date")
     .sortWithinPartitions("app_id", "event_ts")
     .write.mode("overwrite")
     .partitionBy("event_date")
     .parquet(f"{BASE}/processed/events"))

    # On relit le Parquet écrit : la suite part des données validées.
    events = spark.read.parquet(f"{BASE}/processed/events")

    # =========================================================================
    # 6. INDICATEURS OPÉRATIONNELS : une ligne par jour, application, environnement
    # =========================================================================
    indicateurs = (
        events
        .groupBy("event_date", "app_id", "app_name", "team_id", "team_name",
                 "criticality", "environment", "sla_ms", "availability_target")
        .agg(
            F.count("*").alias("event_count"),
            F.sum(F.col("is_server_error").cast("int")).alias("server_error_count"),
            F.sum(F.col("is_client_error").cast("int")).alias("client_error_count"),
            F.sum(F.col("sla_breach").cast("int")).alias("sla_breach_count"),
            F.round(F.avg("response_time_ms"), 1).alias("avg_response_time_ms"),
            F.percentile_approx("response_time_ms", 0.95).alias("p95_response_time_ms"),
        )
        .withColumn("server_error_rate", F.round(F.col("server_error_count") / F.col("event_count"), 4))
        .withColumn("sla_breach_rate", F.round(F.col("sla_breach_count") / F.col("event_count"), 4))
        # Disponibilité = part des appels sans panne (5xx), à comparer à l'objectif du SLA
        .withColumn("availability_pct", F.round(100 * (1 - F.col("server_error_rate")), 2))
    )
    indicateurs.coalesce(1).write.mode("overwrite").parquet(f"{BASE}/processed/daily_app_metrics")

    # =========================================================================
    # 7. DÉTECTION D'INCIDENTS
    # On découpe la production en tranches d'une heure par application.
    # Une tranche devient un incident si elle a assez d'appels ET trop
    # d'erreurs serveur ou trop d'appels hors SLA.
    # =========================================================================
    par_heure = (
        events
        .filter(F.col("environment") == "prod")
        .withColumn("window_start", F.date_trunc("hour", "event_ts"))
        .groupBy("event_date", "window_start", "app_id", "app_name", "team_name", "criticality")
        .agg(
            F.count("*").alias("event_count"),
            F.round(F.avg(F.col("is_server_error").cast("int")), 4).alias("server_error_rate"),
            F.round(F.avg(F.col("sla_breach").cast("int")), 4).alias("sla_breach_rate"),
            F.percentile_approx("response_time_ms", 0.95).alias("p95_response_time_ms"),
        )
    )
    trop_erreurs = F.col("server_error_rate") >= INCIDENT_TAUX_ERREUR
    trop_lent = F.col("sla_breach_rate") >= INCIDENT_TAUX_HORS_SLA

    incidents = (
        par_heure
        .filter((F.col("event_count") >= INCIDENT_MIN_APPELS) & (trop_erreurs | trop_lent))
        .withColumn("incident_id", F.concat(F.lit("INC-"), F.date_format("window_start", "yyyyMMddHH"),
                                            F.lit("-"), F.col("app_id")))
        .withColumn("trigger_rule", F.when(trop_erreurs & trop_lent, "ERREURS_ET_LENTEUR")
                                     .when(trop_erreurs, "ERREURS")
                                     .otherwise("LENTEUR"))
        # Une application critique est toujours un incident CRITIQUE.
        .withColumn("severity", F.when(F.col("criticality") == "critical", "CRITIQUE").otherwise("MAJEUR"))
    )
    incidents.coalesce(1).write.mode("overwrite").parquet(f"{BASE}/processed/incidents")

    # =========================================================================
    # 8. RÉSUMÉ D'EXÉCUTION
    # Une ligne ajoutée à chaque exécution dans audit/run_summary (historique),
    # et le même résumé affiché à l'écran.
    # =========================================================================
    total = controles.count()
    rejets_par_motif = {r["rejection_reason"]: r["count"]
                        for r in rejets.groupBy("rejection_reason").count().collect()}
    nb_rejets = sum(rejets_par_motif.values())
    nb_incidents = spark.read.parquet(f"{BASE}/processed/incidents").count()
    nb_fichiers = len(spark.read.parquet(f"{BASE}/processed/events").inputFiles())

    resume = spark.createDataFrame([(
        run_id,
        datetime.fromtimestamp(debut).isoformat(timespec="seconds"),
        round(time.time() - debut, 1),
        total,
        total - nb_rejets,
        nb_rejets,
        str(rejets_par_motif),
        nb_incidents,
        nb_fichiers,
    )], "run_id string, started_at string, duration_seconds double, input_rows long, "
        "valid_rows long, rejected_rows long, rejects_by_reason string, "
        "incident_count long, events_output_files long")
    resume.write.mode("append").parquet(f"{BASE}/audit/run_summary")

    print("[dora] ===== Résumé d'exécution =====")
    print(f"[dora] lignes lues     : {total}")
    print(f"[dora] lignes valides  : {total - nb_rejets}")
    print(f"[dora] lignes rejetées : {nb_rejets} {rejets_par_motif}")
    print(f"[dora] incidents       : {nb_incidents}")
    print(f"[dora] fichiers events : {nb_fichiers}")
    print(f"[dora] durée           : {round(time.time() - debut, 1)} s")

    spark.stop()


if __name__ == "__main__":
    main()
