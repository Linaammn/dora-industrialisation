"""Détection des incidents à investiguer.

Principe : on découpe la production en fenêtres d'une heure par application.
Une fenêtre devient un incident si, avec assez d'appels pour être
significative, elle présente :
  - un taux d'erreurs serveur (5xx) anormal, ou
  - une majorité d'appels hors SLA.

Chaque incident garde un lien vers la partition HDFS des événements qui le
justifient (evidence_path) : on peut remonter de l'incident à la preuve.
"""

from pyspark.sql import functions as F

from dora_pipeline.config import IncidentRules


def detect_incidents(events, events_path, run_id, rules: IncidentRules = IncidentRules()):
    hourly = (
        events
        .filter(F.col("is_prod"))
        .withColumn("window_start", F.date_trunc("hour", "event_ts"))
        .groupBy(
            "event_date", "window_start", "app_id", "app_name", "team_id",
            "team_name", "criticality", "sla_ms",
        )
        .agg(
            F.count("*").alias("event_count"),
            F.sum(F.col("is_server_error").cast("int")).alias("server_error_count"),
            F.sum(F.col("is_sla_breach_computed").cast("int")).alias("sla_breach_count"),
            F.percentile_approx("response_time_ms", 0.95).alias("p95_response_time_ms"),
            F.mode("error_code").alias("main_error_code"),
            F.mode("dependency").alias("main_dependency"),
            F.countDistinct("host").alias("host_count"),
        )
        .withColumn("server_error_rate", F.round(F.col("server_error_count") / F.col("event_count"), 4))
        .withColumn("sla_breach_rate", F.round(F.col("sla_breach_count") / F.col("event_count"), 4))
    )

    significant = F.col("event_count") >= rules.min_events_per_hour
    error_spike = F.col("server_error_rate") >= rules.server_error_rate_threshold
    latency_spike = F.col("sla_breach_rate") >= rules.sla_breach_rate_threshold

    trigger = (
        F.when(error_spike & latency_spike, "SERVER_ERRORS_AND_LATENCY")
         .when(error_spike, "SERVER_ERROR_RATE")
         .when(latency_spike, "SLA_BREACH_RATE")
    )

    # CRITICAL : appli critique, ou taux d'erreur très élevé.
    severity = (
        F.when(
            (F.col("criticality") == "critical")
            | (F.col("server_error_rate") >= rules.critical_server_error_rate),
            "CRITICAL",
        ).otherwise("MAJOR")
    )

    incidents = (
        hourly
        .filter(significant & (error_spike | latency_spike))
        .withColumn("trigger_rule", trigger)
        .withColumn("incident_severity", severity)
        .withColumn(
            "incident_id",
            F.concat(F.lit("INC-"), F.date_format("window_start", "yyyyMMddHH"), F.lit("-"), F.col("app_id")),
        )
        .withColumn("window_end", F.col("window_start") + F.expr("INTERVAL 1 HOUR"))
        .withColumn("status", F.lit("OPEN"))
        .withColumn("evidence_path", F.concat(F.lit(f"{events_path}/event_date="), F.col("event_date").cast("string")))
        .withColumn("detected_by_run_id", F.lit(run_id))
    )

    return incidents.select(
        "incident_id", "event_date", "window_start", "window_end",
        "app_id", "app_name", "team_id", "team_name", "criticality",
        "incident_severity", "trigger_rule", "status",
        "event_count", "server_error_count", "server_error_rate",
        "sla_breach_count", "sla_breach_rate", "sla_ms", "p95_response_time_ms",
        "main_error_code", "main_dependency", "host_count",
        "evidence_path", "detected_by_run_id",
    ).orderBy("window_start", "app_id")
