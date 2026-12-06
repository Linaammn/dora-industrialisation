-- =============================================================================
-- 04 - Zone PROCESSED : résultats Spark (Parquet, compression Snappy)
--
-- Les types déclarés ici doivent correspondre aux types écrits par Spark
-- (spark/src/dora_pipeline/transforms.py et metrics.py). Avec Parquet, Hive
-- lit les colonnes PAR NOM : l'ordre compte moins qu'en CSV, mais un type
-- différent provoque une erreur de lecture.
-- =============================================================================

USE ${hivevar:db};

-- Événements valides, typés et enrichis : 1 dossier event_date=... par jour,
-- 1 fichier Parquet par dossier, trié par app_id puis event_ts.
CREATE EXTERNAL TABLE IF NOT EXISTS processed_events (
  event_id                STRING,
  request_id              STRING,
  trace_id                STRING,
  session_id              STRING,
  event_ts                TIMESTAMP,
  event_hour              INT,
  app_id                  STRING,
  app_name                STRING,
  team_id                 STRING,
  team_name               STRING,
  team_domain             STRING,
  criticality             STRING,
  tier                    STRING,
  runtime                 STRING,
  service_name            STRING,
  service_audience        STRING,
  endpoint                STRING,
  environment             STRING,
  is_prod                 BOOLEAN,
  region                  STRING,
  primary_region          STRING,
  event_type              STRING,
  host                    STRING,
  pod_name                STRING,
  dependency              STRING,
  deployment_id           STRING,
  build_version           STRING,
  deployment_strategy     STRING,
  deployed_at             TIMESTAMP,
  user_type               STRING,
  channel                 STRING,
  status_code             INT,
  status_class            STRING,
  is_server_error         BOOLEAN,
  is_client_error         BOOLEAN,
  response_time_ms        INT,
  bytes_in                BIGINT,
  bytes_out               BIGINT,
  retry_count             INT,
  severity                STRING,
  error_code              STRING,
  is_sla_breach           BOOLEAN,
  is_sla_breach_computed  BOOLEAN,
  sla_ms                  INT,
  sla_ratio               DOUBLE,
  latency_bucket          STRING,
  availability_target     DOUBLE,
  rto_minutes             INT,
  rpo_minutes             INT,
  message                 STRING,
  quality_flags           STRING,
  quality_flag_count      INT,
  source_file             STRING,
  run_id                  STRING
)
COMMENT 'Événements valides typés et enrichis par Spark'
PARTITIONED BY (event_date STRING)
STORED AS PARQUET
LOCATION '${hivevar:base_path}/processed/events';

-- Les tables d'indicateurs font quelques centaines à quelques milliers de
-- lignes : elles ne sont PAS partitionnées (un seul fichier chacune).
-- Les découper par date créerait des dizaines de fichiers de quelques Ko.

CREATE EXTERNAL TABLE IF NOT EXISTS processed_daily_app_metrics (
  event_date                 STRING,
  app_id                     STRING,
  app_name                   STRING,
  team_id                    STRING,
  team_name                  STRING,
  criticality                STRING,
  tier                       STRING,
  environment                STRING,
  event_count                BIGINT,
  server_error_count         BIGINT,
  client_error_count         BIGINT,
  server_error_rate          DOUBLE,
  client_error_rate          DOUBLE,
  sla_ms                     INT,
  sla_breach_count           BIGINT,
  sla_breach_rate            DOUBLE,
  availability_pct           DOUBLE,
  availability_target        DOUBLE,
  availability_target_met    BOOLEAN,
  avg_response_time_ms       DOUBLE,
  p50_response_time_ms       INT,
  p95_response_time_ms       INT,
  p99_response_time_ms       INT,
  max_response_time_ms       INT,
  total_retries              BIGINT,
  distinct_sessions          BIGINT,
  total_bytes_out            BIGINT,
  events_with_quality_flags  BIGINT
)
COMMENT 'Indicateurs par jour, application et environnement'
STORED AS PARQUET
LOCATION '${hivevar:base_path}/processed/daily_app_metrics';

CREATE EXTERNAL TABLE IF NOT EXISTS processed_daily_team_metrics (
  event_date                 STRING,
  team_id                    STRING,
  team_name                  STRING,
  team_domain                STRING,
  environment                STRING,
  application_count          BIGINT,
  event_count                BIGINT,
  server_error_count         BIGINT,
  server_error_rate          DOUBLE,
  client_error_count         BIGINT,
  sla_breach_count           BIGINT,
  sla_breach_rate            DOUBLE,
  avg_response_time_ms       DOUBLE,
  p95_response_time_ms       INT,
  max_response_time_ms       INT,
  total_retries              BIGINT,
  events_with_quality_flags  BIGINT
)
COMMENT 'Indicateurs par jour, équipe et environnement'
STORED AS PARQUET
LOCATION '${hivevar:base_path}/processed/daily_team_metrics';

CREATE EXTERNAL TABLE IF NOT EXISTS processed_team_budget_kpis (
  team_id                        STRING,
  team_name                      STRING,
  budget_domain                  STRING,
  budget_year                    INT,
  currency                       STRING,
  period_start                   STRING,
  period_end                     STRING,
  period_days                    BIGINT,
  application_count              BIGINT,
  prod_event_count               BIGINT,
  prod_server_error_count        BIGINT,
  prod_server_error_rate         DOUBLE,
  prod_sla_breach_count          BIGINT,
  prod_sla_breach_rate           DOUBLE,
  incident_count                 BIGINT,
  critical_incident_count        BIGINT,
  annual_budget                  DOUBLE,
  cloud_budget                   DOUBLE,
  run_budget                     DOUBLE,
  compliance_budget              DOUBLE,
  run_budget_ratio               DOUBLE,
  run_budget_period              DOUBLE,
  run_cost_per_1k_events         DOUBLE,
  incidents_per_100k_run_budget  DOUBLE
)
COMMENT 'Indicateurs de production par équipe rapprochés du budget run (période complète)'
STORED AS PARQUET
LOCATION '${hivevar:base_path}/processed/team_budget_kpis';

CREATE EXTERNAL TABLE IF NOT EXISTS processed_deployment_metrics (
  deployment_id             STRING,
  app_id                    STRING,
  build_version             STRING,
  deployment_strategy       STRING,
  deployed_at               TIMESTAMP,
  event_count               BIGINT,
  server_error_count        BIGINT,
  server_error_rate         DOUBLE,
  sla_breach_count          BIGINT,
  sla_breach_rate           DOUBLE,
  p95_response_time_ms      INT,
  events_before_deployment  BIGINT,
  first_event_ts            TIMESTAMP,
  last_event_ts             TIMESTAMP
)
COMMENT 'Comportement de chaque version déployée'
STORED AS PARQUET
LOCATION '${hivevar:base_path}/processed/deployment_metrics';

CREATE EXTERNAL TABLE IF NOT EXISTS processed_incidents (
  incident_id           STRING,
  event_date            STRING,
  window_start          TIMESTAMP,
  window_end            TIMESTAMP,
  app_id                STRING,
  app_name              STRING,
  team_id               STRING,
  team_name             STRING,
  criticality           STRING,
  incident_severity     STRING,
  trigger_rule          STRING,
  status                STRING,
  event_count           BIGINT,
  server_error_count    BIGINT,
  server_error_rate     DOUBLE,
  sla_breach_count      BIGINT,
  sla_breach_rate       DOUBLE,
  sla_ms                INT,
  p95_response_time_ms  INT,
  main_error_code       STRING,
  main_dependency       STRING,
  host_count            BIGINT,
  evidence_path         STRING,
  detected_by_run_id    STRING
)
COMMENT 'Incidents détectés (fenêtres d une heure en production)'
STORED AS PARQUET
LOCATION '${hivevar:base_path}/processed/incidents';
