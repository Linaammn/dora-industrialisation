"""Typage, enrichissement et colonnes dérivées."""

from pyspark.sql import functions as F

from dora_pipeline.schemas import LOG_TYPED_COLUMNS

TS_FORMAT = "yyyy-MM-dd'T'HH:mm:ss"

# Préfixe des colonnes typées : on garde aussi la valeur brute (STRING) pour
# pouvoir écrire dans les rejets exactement ce qui a été reçu.
TYPED_PREFIX = "t_"


def add_typed_columns(raw_logs):
    """Ajoute une version typée de chaque colonne non textuelle.

    Une conversion qui échoue donne NULL : quality.py compare la valeur brute
    et la valeur typée pour détecter les erreurs de type.
    """
    df = raw_logs
    for column, target_type in LOG_TYPED_COLUMNS.items():
        df = df.withColumn(TYPED_PREFIX + column, F.trim(F.col(column)).cast(target_type))

    return (
        df
        .withColumn(TYPED_PREFIX + "event_ts", F.to_timestamp(F.trim("event_ts"), TS_FORMAT))
        .withColumn(TYPED_PREFIX + "event_date", F.to_date(F.trim("event_date"), "yyyy-MM-dd"))
    )


def join_references(logs, refs):
    """Enrichit chaque événement avec les référentiels (jointures LEFT).

    LEFT et non INNER : un événement dont l'application est inconnue ne doit
    pas disparaître silencieusement, il doit être rejeté avec un motif
    (UNKNOWN_APP_ID) et rester visible dans la zone audit.

    F.broadcast : chaque référentiel fait moins de 50 lignes, il est copié
    sur tous les exécuteurs ; les 900 000 logs ne sont pas redistribués
    sur le réseau (pas de shuffle).
    """
    apps = refs["applications"].select(
        "app_id", "app_name",
        F.col("team_id").alias("ref_team_id"),
        "criticality", "runtime", "tier", "primary_region",
    )
    teams = refs["teams"].select(
        F.col("team_id").alias("ref_team_id"), "team_name",
        F.col("domain").alias("team_domain"), F.col("location").alias("team_location"),
    )
    sla = refs["sla_contracts"].select(
        "app_id", "sla_ms", "availability_target", "rto_minutes", "rpo_minutes",
    )
    deployments = refs["deployments"].select(
        "deployment_id",
        F.col("app_id").alias("deployment_app_id"),
        F.col("build_version").alias("deployment_build_version"),
        "deployed_at",
        F.col("strategy").alias("deployment_strategy"),
    )
    services = refs["services"].select(
        "app_id", "endpoint", F.col("audience").alias("service_audience"),
    )

    return (
        logs
        .join(F.broadcast(apps), on="app_id", how="left")
        .join(F.broadcast(teams), on="ref_team_id", how="left")
        .join(F.broadcast(sla), on="app_id", how="left")
        .join(F.broadcast(deployments), on="deployment_id", how="left")
        .join(F.broadcast(services), on=["app_id", "endpoint"], how="left")
    )


def add_derived_columns(logs):
    """Indicateurs calculés au niveau de l'événement.

    Les codes HTTP 5xx sont des erreurs serveur (indisponibilité du point de
    vue DORA). Les 4xx sont des erreurs client : comptées à part, elles ne
    dégradent pas la disponibilité du service.

    Les tranches de latence sont relatives au SLA de chaque application
    (250 ms pour une appli critique, 1 500 ms pour une appli low) : un seuil
    absolu unique n'aurait pas de sens.
    """
    status = F.col(TYPED_PREFIX + "status_code")
    response_time = F.col(TYPED_PREFIX + "response_time_ms")
    sla_ratio = response_time / F.col("sla_ms")

    return (
        logs
        .withColumn("status_class", F.concat((status / 100).cast("int").cast("string"), F.lit("xx")))
        .withColumn("is_server_error", status >= 500)
        .withColumn("is_client_error", (status >= 400) & (status < 500))
        .withColumn("is_sla_breach_computed", response_time > F.col("sla_ms"))
        .withColumn("sla_ratio", F.round(sla_ratio, 3))
        .withColumn(
            "latency_bucket",
            F.when(sla_ratio <= 1, "within_sla")
             .when(sla_ratio <= 2, "degraded")
             .otherwise("critical"),
        )
        .withColumn("is_prod", F.col("environment") == "prod")
    )


def processed_event_columns():
    """Colonnes de la table processed/events, dans l'ordre du DDL Hive
    (hive/ddl/04_processed_tables.sql). Tout changement ici doit y être reporté.

    Fonction (et non constante) : F.col() exige une SparkSession active."""
    return [
        # identification
        "event_id", "request_id", "trace_id", "session_id",
        # temps
        F.col(TYPED_PREFIX + "event_ts").alias("event_ts"),
        F.col(TYPED_PREFIX + "event_hour").alias("event_hour"),
        # application et équipe (log + référentiels)
        "app_id", "app_name", "team_id", "team_name", "team_domain",
        "criticality", "tier", "runtime",
        "service_name", "service_audience", "endpoint",
        "environment", "is_prod", "region", "primary_region",
        # technique
        "event_type", "host", "pod_name", "dependency",
        "deployment_id", "build_version", "deployment_strategy", "deployed_at",
        "user_type", "channel",
        # mesures
        F.col(TYPED_PREFIX + "status_code").alias("status_code"),
        "status_class", "is_server_error", "is_client_error",
        F.col(TYPED_PREFIX + "response_time_ms").alias("response_time_ms"),
        F.col(TYPED_PREFIX + "bytes_in").alias("bytes_in"),
        F.col(TYPED_PREFIX + "bytes_out").alias("bytes_out"),
        F.col(TYPED_PREFIX + "retry_count").alias("retry_count"),
        # SLA et qualité
        "severity", "error_code",
        F.col(TYPED_PREFIX + "is_sla_breach").alias("is_sla_breach"),
        "is_sla_breach_computed", "sla_ms", "sla_ratio", "latency_bucket",
        "availability_target", "rto_minutes", "rpo_minutes",
        "message", "quality_flags", "quality_flag_count",
        # traçabilité
        "source_file", "run_id",
        # partition (toujours en dernier)
        F.col(TYPED_PREFIX + "event_date").alias("event_date"),
    ]
