-- Table sur les logs bruts (fichiers CSV de raw/application_logs).
-- EXTERNAL : si on supprime la table, les fichiers restent dans HDFS.
-- PARTITIONED BY : une partition par dossier year=/month=/day=.
USE dora;

CREATE EXTERNAL TABLE IF NOT EXISTS raw_application_logs (
  event_id          STRING,
  event_ts          STRING,
  event_date        STRING,
  event_hour        INT,
  app_id            STRING,
  team_id           STRING,
  service_name      STRING,
  environment       STRING,
  region            STRING,
  endpoint          STRING,
  event_type        STRING,
  severity          STRING,
  status_code       INT,
  response_time_ms  INT,
  bytes_in          BIGINT,
  bytes_out         BIGINT,
  request_id        STRING,
  trace_id          STRING,
  session_id        STRING,
  user_type         STRING,
  channel           STRING,
  dependency        STRING,
  deployment_id     STRING,
  build_version     STRING,
  host              STRING,
  pod_name          STRING,
  retry_count       INT,
  error_code        STRING,
  is_sla_breach     BOOLEAN,
  message           STRING
)
PARTITIONED BY (year STRING, month STRING, day STRING)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/user/hadoop/datalake/raw/application_logs'
TBLPROPERTIES ('skip.header.line.count' = '1');
