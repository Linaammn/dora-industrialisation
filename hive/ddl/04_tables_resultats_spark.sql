-- Tables sur les résultats écrits par Spark (format Parquet).
-- Les types sont les mêmes que ceux écrits par spark/dora_pipeline.py.
USE dora;

-- Événements valides et enrichis, une partition par jour.
CREATE EXTERNAL TABLE IF NOT EXISTS processed_events (
  event_id STRING, event_ts TIMESTAMP, event_hour INT,
  app_id STRING, app_name STRING, criticality STRING, tier STRING,
  team_id STRING, team_name STRING, service_name STRING,
  environment STRING, region STRING, endpoint STRING,
  event_type STRING, severity STRING,
  status_code INT, response_time_ms INT, bytes_in BIGINT, bytes_out BIGINT,
  request_id STRING, trace_id STRING, session_id STRING,
  user_type STRING, channel STRING, dependency STRING,
  deployment_id STRING, build_version STRING, host STRING, pod_name STRING,
  retry_count INT, error_code STRING, is_sla_breach BOOLEAN, message STRING,
  sla_ms INT, availability_target DOUBLE,
  is_server_error BOOLEAN, is_client_error BOOLEAN, sla_breach BOOLEAN
)
PARTITIONED BY (event_date STRING)
STORED AS PARQUET
LOCATION '/user/hadoop/datalake/processed/events';

-- Indicateurs par jour, application et environnement.
CREATE EXTERNAL TABLE IF NOT EXISTS processed_daily_app_metrics (
  event_date DATE, app_id STRING, app_name STRING, team_id STRING, team_name STRING,
  criticality STRING, environment STRING, sla_ms INT, availability_target DOUBLE,
  event_count BIGINT, server_error_count BIGINT, client_error_count BIGINT,
  sla_breach_count BIGINT, avg_response_time_ms DOUBLE, p95_response_time_ms INT,
  server_error_rate DOUBLE, sla_breach_rate DOUBLE, availability_pct DOUBLE
)
STORED AS PARQUET
LOCATION '/user/hadoop/datalake/processed/daily_app_metrics';

-- Incidents détectés par Spark.
CREATE EXTERNAL TABLE IF NOT EXISTS processed_incidents (
  event_date DATE, window_start TIMESTAMP, app_id STRING, app_name STRING,
  team_name STRING, criticality STRING, event_count BIGINT,
  server_error_rate DOUBLE, sla_breach_rate DOUBLE, p95_response_time_ms INT,
  incident_id STRING, trigger_rule STRING, severity STRING
)
STORED AS PARQUET
LOCATION '/user/hadoop/datalake/processed/incidents';
