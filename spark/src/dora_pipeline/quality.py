"""Règles de qualité.

Deux niveaux :

* Règles BLOQUANTES -> la ligne est rejetée et écrite dans audit/rejects avec
  son motif. Elle n'entre pas dans les indicateurs.
* Règles d'AVERTISSEMENT -> la ligne est gardée (l'événement a bien eu lieu),
  mais une étiquette est ajoutée dans la colonne quality_flags. On peut ainsi
  mesurer l'anomalie sans perdre de données.

Chaque ligne rejetée reçoit UN motif : le premier dans l'ordre ci-dessous
(du plus grave au moins grave).
"""

from pyspark.sql import Window
from pyspark.sql import functions as F

from dora_pipeline.schemas import CORRUPT_RECORD_COLUMN, LOG_TYPED_COLUMNS, MANDATORY_LOG_FIELDS
from dora_pipeline.transforms import TYPED_PREFIX

# --------------------------------------------------------------------------
# Catalogue des règles (utilisé aussi pour l'audit)
# --------------------------------------------------------------------------

BLOCKING_RULES = {
    "MALFORMED_LINE": "Ligne CSV illisible (nombre de colonnes incorrect)",
    "MISSING_MANDATORY_FIELD": "Champ obligatoire vide (event_id, event_ts, app_id, status_code, response_time_ms, request_id, environment)",
    "INVALID_TIMESTAMP": "event_ts absent du format yyyy-MM-ddTHH:mm:ss",
    "INVALID_TYPE": "Valeur non convertible dans le type attendu (entier, booléen)",
    "OUT_OF_RANGE": "Valeur hors domaine (status_code hors 100-599, durée, octets ou retries négatifs)",
    "INVALID_ENVIRONMENT": "environment différent de prod / preprod",
    "DATE_PARTITION_MISMATCH": "Date de l'événement différente de la partition HDFS qui le contient",
    "UNKNOWN_APP_ID": "app_id absent du référentiel des applications",
    "DUPLICATE_EVENT_ID": "event_id déjà présent (seule la première occurrence est gardée)",
}

WARNING_RULES = {
    "DEPLOYMENT_AFTER_EVENT": "Le déploiement cité est daté après l'événement",
    "UNKNOWN_DEPLOYMENT": "deployment_id absent du référentiel des déploiements",
    "BUILD_VERSION_MISMATCH": "build_version différente de celle du déploiement cité",
    "TEAM_MISMATCH": "team_id du log différent de l'équipe propriétaire de l'application",
    "SLA_FLAG_INCONSISTENT": "is_sla_breach fourni incohérent avec response_time_ms > sla_ms",
    "SEVERITY_INCONSISTENT": "severity incohérente avec le code HTTP (5xx=ERROR, 4xx=WARN, sinon INFO)",
    "ERROR_WITHOUT_ERROR_CODE": "Code HTTP >= 400 sans error_code",
    "EVENT_HOUR_MISMATCH": "event_hour différent de l'heure de event_ts",
}

VALID_ENVIRONMENTS = ["prod", "preprod"]


def _first_matching(conditions):
    """Retourne le nom de la première condition vraie (ou NULL)."""
    expr = F.lit(None).cast("string")
    for name, condition in reversed(conditions):
        expr = F.when(condition, F.lit(name)).otherwise(expr)
    return expr


def _is_blank(column):
    return F.col(column).isNull() | (F.trim(F.col(column)) == "")


def add_rejection_reason(logs):
    """Ajoute rejection_reason (NULL si la ligne est valide) et
    rejection_detail (la colonne en cause)."""

    missing_field = _first_matching([(c, _is_blank(c)) for c in MANDATORY_LOG_FIELDS])

    # Erreur de type : une valeur brute non vide dont la conversion a échoué.
    type_error = _first_matching([
        (c, ~_is_blank(c) & F.col(TYPED_PREFIX + c).isNull())
        for c in LOG_TYPED_COLUMNS
    ])

    status = F.col(TYPED_PREFIX + "status_code")
    out_of_range = _first_matching([
        ("status_code", (status < 100) | (status > 599)),
        ("response_time_ms", F.col(TYPED_PREFIX + "response_time_ms") < 0),
        ("bytes_in", F.col(TYPED_PREFIX + "bytes_in") < 0),
        ("bytes_out", F.col(TYPED_PREFIX + "bytes_out") < 0),
        ("retry_count", F.col(TYPED_PREFIX + "retry_count") < 0),
        ("event_hour", (F.col(TYPED_PREFIX + "event_hour") < 0) | (F.col(TYPED_PREFIX + "event_hour") > 23)),
    ])

    event_day = F.date_format(F.col(TYPED_PREFIX + "event_ts"), "yyyy-MM-dd")

    reason = (
        F.when(F.col(CORRUPT_RECORD_COLUMN).isNotNull(), "MALFORMED_LINE")
         .when(missing_field.isNotNull(), "MISSING_MANDATORY_FIELD")
         .when(F.col(TYPED_PREFIX + "event_ts").isNull(), "INVALID_TIMESTAMP")
         .when(type_error.isNotNull(), "INVALID_TYPE")
         .when(out_of_range.isNotNull(), "OUT_OF_RANGE")
         .when(~F.col("environment").isin(VALID_ENVIRONMENTS), "INVALID_ENVIRONMENT")
         .when(event_day != F.col("source_date"), "DATE_PARTITION_MISMATCH")
         .when(F.col("app_name").isNull(), "UNKNOWN_APP_ID")
    )
    detail = (
        F.when(F.col(CORRUPT_RECORD_COLUMN).isNotNull(), F.lit(None))
         .when(missing_field.isNotNull(), missing_field)
         .when(F.col(TYPED_PREFIX + "event_ts").isNull(), F.lit("event_ts"))
         .when(type_error.isNotNull(), type_error)
         .when(out_of_range.isNotNull(), out_of_range)
         .when(~F.col("environment").isin(VALID_ENVIRONMENTS), F.lit("environment"))
         .when(event_day != F.col("source_date"), F.lit("event_ts"))
         .when(F.col("app_name").isNull(), F.lit("app_id"))
    )

    logs = logs.withColumn("rejection_reason", reason).withColumn("rejection_detail", detail)

    # Doublons : parmi les lignes valides, on garde la première occurrence de
    # chaque event_id (fichier puis horodatage). Cette règle provoque un
    # shuffle sur event_id : c'est l'étape la plus coûteuse du contrôle.
    first_valid_first = Window.partitionBy("event_id").orderBy(
        F.col("rejection_reason").isNull().desc(), "source_file", TYPED_PREFIX + "event_ts",
    )
    is_duplicate = (
        F.col("rejection_reason").isNull()
        & F.col("event_id").isNotNull()
        & (F.row_number().over(first_valid_first) > 1)
    )
    return (
        logs
        .withColumn("rejection_detail", F.when(is_duplicate, F.lit("event_id")).otherwise(F.col("rejection_detail")))
        .withColumn("rejection_reason", F.when(is_duplicate, F.lit("DUPLICATE_EVENT_ID")).otherwise(F.col("rejection_reason")))
    )


def add_quality_flags(logs):
    """Ajoute quality_flags (étiquettes séparées par des virgules) et
    quality_flag_count. Ces règles ne rejettent pas la ligne."""
    status = F.col(TYPED_PREFIX + "status_code")
    expected_severity = F.when(status >= 500, "ERROR").when(status >= 400, "WARN").otherwise("INFO")

    checks = {
        "DEPLOYMENT_AFTER_EVENT": F.col("deployed_at") > F.col(TYPED_PREFIX + "event_ts"),
        "UNKNOWN_DEPLOYMENT": F.col("deployment_id").isNotNull() & F.col("deployment_app_id").isNull(),
        "BUILD_VERSION_MISMATCH": F.col("deployment_build_version").isNotNull()
            & (F.col("build_version") != F.col("deployment_build_version")),
        "TEAM_MISMATCH": F.col("ref_team_id").isNotNull() & (F.col("team_id") != F.col("ref_team_id")),
        "SLA_FLAG_INCONSISTENT": F.col(TYPED_PREFIX + "is_sla_breach") != F.col("is_sla_breach_computed"),
        "SEVERITY_INCONSISTENT": F.col("severity") != expected_severity,
        "ERROR_WITHOUT_ERROR_CODE": (status >= 400) & _is_blank("error_code"),
        "EVENT_HOUR_MISMATCH": F.col(TYPED_PREFIX + "event_hour") != F.hour(TYPED_PREFIX + "event_ts"),
    }

    flags = F.array(*[F.when(cond, F.lit(name)) for name, cond in checks.items()])
    present = F.filter(flags, lambda x: x.isNotNull())
    return (
        logs
        .withColumn("quality_flags", F.concat_ws(",", present))
        .withColumn("quality_flag_count", F.size(present))
    )


def warning_counts(valid_events):
    """Nombre d'événements concernés par chaque avertissement (1 passe)."""
    aggregations = [
        F.sum(F.when(F.array_contains(F.split("quality_flags", ","), name), 1).otherwise(0)).alias(name)
        for name in WARNING_RULES
    ]
    row = valid_events.agg(*aggregations).collect()[0]
    return {name: int(row[name] or 0) for name in WARNING_RULES}


# Colonnes de audit/rejects : les valeurs BRUTES reçues + le motif.
# (_corrupt_record est renommé raw_line à l'écriture : Hive refuse les noms
# de colonne commençant par un tiret bas sans guillemets.)
REJECT_COLUMNS = [
    "rejection_reason", "rejection_detail",
    "event_id", "event_ts", "event_date", "app_id", "team_id", "environment",
    "status_code", "response_time_ms", "request_id", "deployment_id",
    CORRUPT_RECORD_COLUMN, "source_file", "run_id", "source_date",
]


# --------------------------------------------------------------------------
# Contrôle au niveau du jeu de données : journées rejouées
# --------------------------------------------------------------------------

DATASET_RULES = {
    "REPLAYED_DAY_CONTENT": "Journée dont le contenu (hors event_id et date) est identique à une journée antérieure",
}


def detect_replayed_days(events):
    """Repère les journées dont le contenu est la copie d'une autre journée.

    Le contrôle DUPLICATE_EVENT_ID ne voit rien si les identifiants ont été
    régénérés. On calcule donc une empreinte de chaque événement SANS
    event_id ni date (heure dans la journée, appli, mesures, trace_id,
    session_id, numéro de séquence de request_id...), puis une empreinte
    de la journée (SHA-256 des empreintes triées). Deux journées de même
    empreinte ont exactement le même contenu.

    Ce contrôle porte sur TOUTES les dates traitées : il ne peut pas être
    fait ligne par ligne, d'où une table dédiée (audit/replayed_days).
    """
    event_fingerprint = F.xxhash64(
        F.date_format("event_ts", "HH:mm:ss"), "app_id", "environment", "region",
        "status_code", "response_time_ms", "bytes_in", "bytes_out",
        F.regexp_extract("request_id", r"(\d+)$", 1), "trace_id", "session_id",
        "host", "deployment_id",
    )
    days = (
        events
        .withColumn("fp", event_fingerprint)
        .groupBy("event_date")
        .agg(
            F.count("*").alias("event_count"),
            F.sha2(F.array_join(F.array_sort(F.collect_list(F.col("fp").cast("string"))), ","), 256)
             .alias("day_fingerprint"),
        )
    )
    groups = days.groupBy("day_fingerprint").agg(
        F.min("event_date").alias("original_date"),
        F.count("*").alias("copies_in_group"),
    )
    return (
        days.join(groups, on="day_fingerprint")
        .withColumn("is_replay", F.col("event_date") != F.col("original_date"))
        .select("event_date", "event_count", "day_fingerprint", "original_date",
                "copies_in_group", "is_replay")
        .orderBy("event_date")
    )
