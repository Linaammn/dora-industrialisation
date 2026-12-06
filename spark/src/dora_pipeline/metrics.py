"""Indicateurs opérationnels calculés à partir de processed/events.

Toutes les agrégations partent des événements VALIDES déjà écrits en Parquet :
les rejets n'entrent jamais dans les indicateurs.
"""

from pyspark.sql import functions as F


def _rate(numerator, denominator):
    return F.round(numerator / denominator, 4)


def _common_measures():
    """Mesures communes aux tables par application et par équipe."""
    return [
        F.count("*").alias("event_count"),
        F.sum(F.col("is_server_error").cast("int")).alias("server_error_count"),
        F.sum(F.col("is_client_error").cast("int")).alias("client_error_count"),
        F.sum(F.col("is_sla_breach_computed").cast("int")).alias("sla_breach_count"),
        F.round(F.avg("response_time_ms"), 1).alias("avg_response_time_ms"),
        F.percentile_approx("response_time_ms", 0.95).alias("p95_response_time_ms"),
        F.max("response_time_ms").alias("max_response_time_ms"),
        F.sum("retry_count").alias("total_retries"),
        F.sum(F.when(F.col("quality_flag_count") > 0, 1).otherwise(0)).alias("events_with_quality_flags"),
    ]


def build_daily_app_metrics(events):
    """Une ligne par jour, application et environnement.

    availability_pct = part des appels sans erreur serveur (5xx). Elle est
    comparée à l'objectif contractuel availability_target (sla_contracts).
    """
    df = (
        events
        .groupBy(
            "event_date", "app_id", "app_name", "team_id", "team_name",
            "criticality", "tier", "environment", "sla_ms", "availability_target",
        )
        .agg(
            *_common_measures(),
            F.percentile_approx("response_time_ms", 0.5).alias("p50_response_time_ms"),
            F.percentile_approx("response_time_ms", 0.99).alias("p99_response_time_ms"),
            F.approx_count_distinct("session_id").alias("distinct_sessions"),
            F.sum("bytes_out").alias("total_bytes_out"),
        )
        .withColumn("server_error_rate", _rate(F.col("server_error_count"), F.col("event_count")))
        .withColumn("client_error_rate", _rate(F.col("client_error_count"), F.col("event_count")))
        .withColumn("sla_breach_rate", _rate(F.col("sla_breach_count"), F.col("event_count")))
        .withColumn("availability_pct", F.round(100 * (1 - F.col("server_error_count") / F.col("event_count")), 3))
        .withColumn("availability_target_met", F.col("availability_pct") >= F.col("availability_target"))
    )
    return df.select(
        "event_date", "app_id", "app_name", "team_id", "team_name", "criticality", "tier",
        "environment", "event_count", "server_error_count", "client_error_count",
        "server_error_rate", "client_error_rate", "sla_ms", "sla_breach_count",
        "sla_breach_rate", "availability_pct", "availability_target", "availability_target_met",
        "avg_response_time_ms", "p50_response_time_ms", "p95_response_time_ms",
        "p99_response_time_ms", "max_response_time_ms", "total_retries",
        "distinct_sessions", "total_bytes_out", "events_with_quality_flags",
    )


def build_daily_team_metrics(events):
    """Une ligne par jour, équipe et environnement."""
    df = (
        events
        .groupBy("event_date", "team_id", "team_name", "team_domain", "environment")
        .agg(
            *_common_measures(),
            F.countDistinct("app_id").alias("application_count"),
        )
        .withColumn("server_error_rate", _rate(F.col("server_error_count"), F.col("event_count")))
        .withColumn("sla_breach_rate", _rate(F.col("sla_breach_count"), F.col("event_count")))
    )
    return df.select(
        "event_date", "team_id", "team_name", "team_domain", "environment",
        "application_count", "event_count", "server_error_count", "server_error_rate",
        "client_error_count", "sla_breach_count", "sla_breach_rate",
        "avg_response_time_ms", "p95_response_time_ms", "max_response_time_ms",
        "total_retries", "events_with_quality_flags",
    )


def build_team_budget_kpis(events, incidents, budgets):
    """Indicateurs par équipe sur toute la période, rapprochés du budget.

    Le budget est annuel alors que les logs couvrent N jours : on le ramène à
    la période (budget x N / 365) avant de calculer un coût par événement.
    Seule la production est comptée, puisque le budget run finance la prod.
    """
    prod = events.filter(F.col("is_prod"))
    activity = (
        prod.groupBy("team_id", "team_name")
        .agg(
            F.min("event_date").alias("period_start"),
            F.max("event_date").alias("period_end"),
            F.countDistinct("event_date").alias("period_days"),
            F.countDistinct("app_id").alias("application_count"),
            F.count("*").alias("prod_event_count"),
            F.sum(F.col("is_server_error").cast("int")).alias("prod_server_error_count"),
            F.sum(F.col("is_sla_breach_computed").cast("int")).alias("prod_sla_breach_count"),
        )
    )
    incident_counts = incidents.groupBy("team_id").agg(
        F.count("*").alias("incident_count"),
        F.sum(F.when(F.col("incident_severity") == "CRITICAL", 1).otherwise(0)).alias("critical_incident_count"),
    )
    run_budget_period = F.col("run_budget") * F.col("period_days") / 365

    df = (
        activity
        .join(F.broadcast(budgets), on="team_id", how="left")
        .join(incident_counts, on="team_id", how="left")
        .fillna(0, subset=["incident_count", "critical_incident_count"])
        .withColumn("prod_server_error_rate", _rate(F.col("prod_server_error_count"), F.col("prod_event_count")))
        .withColumn("prod_sla_breach_rate", _rate(F.col("prod_sla_breach_count"), F.col("prod_event_count")))
        .withColumn("run_budget_period", F.round(run_budget_period, 2))
        .withColumn("run_cost_per_1k_events", F.round(run_budget_period / (F.col("prod_event_count") / 1000), 2))
        .withColumn("incidents_per_100k_run_budget", F.round(F.col("incident_count") / (run_budget_period / 100000), 2))
    )
    return df.select(
        "team_id", "team_name", "budget_domain", "budget_year", "currency",
        "period_start", "period_end", "period_days", "application_count",
        "prod_event_count", "prod_server_error_count", "prod_server_error_rate",
        "prod_sla_breach_count", "prod_sla_breach_rate",
        "incident_count", "critical_incident_count",
        "annual_budget", "cloud_budget", "run_budget", "compliance_budget", "run_budget_ratio",
        "run_budget_period", "run_cost_per_1k_events", "incidents_per_100k_run_budget",
    )


def build_deployment_metrics(events):
    """Comportement de chaque version déployée : permet de repérer une
    version plus instable que les autres (proche de l'indicateur DORA
    « change failure rate »)."""
    df = (
        events
        .groupBy("deployment_id", "app_id", "build_version", "deployment_strategy", "deployed_at")
        .agg(
            F.count("*").alias("event_count"),
            F.sum(F.col("is_server_error").cast("int")).alias("server_error_count"),
            F.sum(F.col("is_sla_breach_computed").cast("int")).alias("sla_breach_count"),
            F.percentile_approx("response_time_ms", 0.95).alias("p95_response_time_ms"),
            F.sum(F.when(F.col("event_ts") < F.col("deployed_at"), 1).otherwise(0)).alias("events_before_deployment"),
            F.min("event_ts").alias("first_event_ts"),
            F.max("event_ts").alias("last_event_ts"),
        )
        .withColumn("server_error_rate", _rate(F.col("server_error_count"), F.col("event_count")))
        .withColumn("sla_breach_rate", _rate(F.col("sla_breach_count"), F.col("event_count")))
    )
    return df.select(
        "deployment_id", "app_id", "build_version", "deployment_strategy", "deployed_at",
        "event_count", "server_error_count", "server_error_rate", "sla_breach_count",
        "sla_breach_rate", "p95_response_time_ms", "events_before_deployment",
        "first_event_ts", "last_event_ts",
    )
