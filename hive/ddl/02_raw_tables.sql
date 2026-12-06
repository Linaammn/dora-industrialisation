-- =============================================================================
-- 02 - Zone RAW : logs bruts CSV, tels que fournis
--
-- Partitions year / month / day = sous-dossiers HDFS fournis par l'enseignant
--   raw/application_logs/year=2026/month=01/day=15/application_logs.csv
-- Les partitions ne sont pas déclarées à la main : MSCK REPAIR TABLE
-- (06_repair_partitions.sql) parcourt les dossiers et les enregistre.
--
-- Typage : Hive applique le schéma à la lecture (schema-on-read). Une valeur
-- non convertible apparaît à NULL, sans erreur : c'est pourquoi le contrôle
-- qualité est fait dans Spark, qui sait dire QUELLE valeur était invalide.
-- event_ts reste en STRING : le format ISO "2026-01-15T23:07:09" (avec T)
-- n'est pas le format TIMESTAMP natif de Hive.
-- =============================================================================

USE ${hivevar:db};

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
COMMENT 'Logs applicatifs bruts (CSV), partitionnés par date de fourniture'
PARTITIONED BY (year STRING, month STRING, day STRING)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '${hivevar:base_path}/raw/application_logs'
TBLPROPERTIES ('skip.header.line.count' = '1');
