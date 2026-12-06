-- =============================================================================
-- 05 - Zone AUDIT : rejets, contrôles qualité et historique des exécutions
-- =============================================================================

USE ${hivevar:db};

-- Lignes rejetées, avec les valeurs BRUTES reçues (STRING) et le motif.
-- source_date = date de la partition raw d'où vient la ligne.
CREATE EXTERNAL TABLE IF NOT EXISTS audit_rejects (
  rejection_reason  STRING,
  rejection_detail  STRING,
  event_id          STRING,
  event_ts          STRING,
  event_date        STRING,
  app_id            STRING,
  team_id           STRING,
  environment       STRING,
  status_code       STRING,
  response_time_ms  STRING,
  request_id        STRING,
  deployment_id     STRING,
  raw_line          STRING,
  source_file       STRING,
  run_id            STRING
)
COMMENT 'Lignes rejetées par les règles bloquantes, avec motif'
PARTITIONED BY (source_date STRING)
STORED AS PARQUET
LOCATION '${hivevar:base_path}/audit/rejects';

-- Une ligne par règle et par exécution (historique : écrit en mode ajout).
CREATE EXTERNAL TABLE IF NOT EXISTS audit_quality_checks (
  run_id          STRING,
  rule_name       STRING,
  rule_level      STRING,
  description     STRING,
  impacted_rows   BIGINT,
  checked_rows    BIGINT,
  impacted_ratio  DOUBLE,
  status          STRING
)
COMMENT 'Résultat de chaque règle qualité à chaque exécution'
STORED AS PARQUET
LOCATION '${hivevar:base_path}/audit/quality_checks';

-- Une ligne par exécution du pipeline (historique).
CREATE EXTERNAL TABLE IF NOT EXISTS audit_run_summary (
  run_id                STRING,
  status                STRING,
  started_at            STRING,
  finished_at           STRING,
  duration_seconds      DOUBLE,
  spark_application_id  STRING,
  base_path             STRING,
  start_date            STRING,
  end_date              STRING,
  processed_dates       BIGINT,
  input_rows            BIGINT,
  valid_rows            BIGINT,
  rejected_rows         BIGINT,
  reject_ratio          DOUBLE,
  rows_with_warnings    BIGINT,
  incident_count        BIGINT,
  replayed_days         BIGINT,
  events_output_files   BIGINT,
  report_path           STRING
)
COMMENT 'Résumé de chaque exécution Spark (le détail JSON est dans audit/runs)'
STORED AS PARQUET
LOCATION '${hivevar:base_path}/audit/run_summary';

-- Contrôle global : journées dont le contenu copie une journée antérieure
-- (identifiants et dates régénérés). Recalculé à chaque exécution.
CREATE EXTERNAL TABLE IF NOT EXISTS audit_replayed_days (
  event_date       STRING,
  event_count      BIGINT,
  day_fingerprint  STRING,
  original_date    STRING,
  copies_in_group  BIGINT,
  is_replay        BOOLEAN
)
COMMENT 'Empreinte de contenu de chaque journée et détection des journées rejouées'
STORED AS PARQUET
LOCATION '${hivevar:base_path}/audit/replayed_days';
