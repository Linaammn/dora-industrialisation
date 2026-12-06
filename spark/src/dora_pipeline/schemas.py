"""Schémas explicites des données DORA.

Deux niveaux de schéma pour les logs :

* RAW_LOG_SCHEMA : tout est lu en STRING. On ne laisse pas Spark deviner les
  types (inferSchema) : une valeur mal formée serait silencieusement remplacée
  par NULL et on perdrait la trace de l'erreur. On lit donc la valeur brute,
  puis on la convertit nous-mêmes (voir quality.py) pour pouvoir rejeter la
  ligne avec un motif précis.
* LOG_TYPED_COLUMNS : le type cible de chaque colonne après conversion.

Les référentiels sont petits et produits par l'équipe : on les lit
directement avec leur type cible.
"""

from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

# Ordre identique à l'en-tête des fichiers CSV fournis.
LOG_COLUMNS = [
    "event_id", "event_ts", "event_date", "event_hour",
    "app_id", "team_id", "service_name", "environment", "region", "endpoint",
    "event_type", "severity", "status_code", "response_time_ms",
    "bytes_in", "bytes_out", "request_id", "trace_id", "session_id",
    "user_type", "channel", "dependency", "deployment_id", "build_version",
    "host", "pod_name", "retry_count", "error_code", "is_sla_breach", "message",
]

CORRUPT_RECORD_COLUMN = "_corrupt_record"

RAW_LOG_SCHEMA = StructType(
    [StructField(name, StringType(), True) for name in LOG_COLUMNS]
    + [StructField(CORRUPT_RECORD_COLUMN, StringType(), True)]
)

# Type cible des colonnes qui ne restent pas en STRING.
# event_ts -> timestamp et event_date -> date sont traités à part (format ISO).
LOG_TYPED_COLUMNS = {
    "event_hour": "int",
    "status_code": "int",
    "response_time_ms": "int",
    "bytes_in": "bigint",
    "bytes_out": "bigint",
    "retry_count": "int",
    "is_sla_breach": "boolean",
}

# Champs sans lesquels un événement est inexploitable -> rejet.
MANDATORY_LOG_FIELDS = [
    "event_id", "event_ts", "app_id", "status_code",
    "response_time_ms", "request_id", "environment",
]

APPLICATIONS_SCHEMA = StructType([
    StructField("app_id", StringType(), False),
    StructField("app_name", StringType(), True),
    StructField("team_id", StringType(), True),
    StructField("criticality", StringType(), True),
    StructField("runtime", StringType(), True),
    StructField("tier", StringType(), True),
    StructField("primary_region", StringType(), True),
])

TEAMS_SCHEMA = StructType([
    StructField("team_id", StringType(), False),
    StructField("team_name", StringType(), True),
    StructField("domain", StringType(), True),
    StructField("location", StringType(), True),
])

TEAM_BUDGETS_SCHEMA = StructType([
    StructField("team_id", StringType(), False),
    StructField("budget_year", IntegerType(), True),
    StructField("currency", StringType(), True),
    StructField("annual_budget", DoubleType(), True),
    StructField("cloud_budget", DoubleType(), True),
    StructField("run_budget", DoubleType(), True),
    StructField("compliance_budget", DoubleType(), True),
    StructField("run_budget_ratio", DoubleType(), True),
    StructField("budget_domain", StringType(), True),
])

SERVICES_SCHEMA = StructType([
    StructField("service_name", StringType(), False),
    StructField("app_id", StringType(), False),
    StructField("endpoint", StringType(), True),
    StructField("audience", StringType(), True),
    StructField("criticality", StringType(), True),
])

SLA_CONTRACTS_SCHEMA = StructType([
    StructField("app_id", StringType(), False),
    StructField("sla_ms", IntegerType(), True),
    StructField("availability_target", DoubleType(), True),
    StructField("rto_minutes", IntegerType(), True),
    StructField("rpo_minutes", IntegerType(), True),
])

# deployed_at est lu en STRING puis converti en timestamp dans io.py.
DEPLOYMENTS_SCHEMA = StructType([
    StructField("deployment_id", StringType(), False),
    StructField("app_id", StringType(), True),
    StructField("build_version", StringType(), True),
    StructField("deployed_at", StringType(), True),
    StructField("strategy", StringType(), True),
])
