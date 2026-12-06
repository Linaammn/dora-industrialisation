-- =============================================================================
-- 03 - Zone REFERENCE : un dossier HDFS par référentiel = une table externe
-- (une table Hive pointe sur un dossier, pas sur un fichier : c'est pour
-- cela que chaque CSV fourni est rangé dans son propre dossier).
-- =============================================================================

USE ${hivevar:db};

CREATE EXTERNAL TABLE IF NOT EXISTS ref_applications (
  app_id          STRING,
  app_name        STRING,
  team_id         STRING,
  criticality     STRING,
  runtime         STRING,
  tier            STRING,
  primary_region  STRING
)
COMMENT 'Référentiel des applications'
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '${hivevar:base_path}/reference/applications'
TBLPROPERTIES ('skip.header.line.count' = '1');

CREATE EXTERNAL TABLE IF NOT EXISTS ref_teams (
  team_id    STRING,
  team_name  STRING,
  domain     STRING,
  location   STRING
)
COMMENT 'Référentiel des équipes responsables'
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '${hivevar:base_path}/reference/teams'
TBLPROPERTIES ('skip.header.line.count' = '1');

CREATE EXTERNAL TABLE IF NOT EXISTS ref_team_budgets (
  team_id            STRING,
  budget_year        INT,
  currency           STRING,
  annual_budget      DOUBLE,
  cloud_budget       DOUBLE,
  run_budget         DOUBLE,
  compliance_budget  DOUBLE,
  run_budget_ratio   DOUBLE,
  budget_domain      STRING
)
COMMENT 'Budgets annuels par équipe'
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '${hivevar:base_path}/reference/team_budgets'
TBLPROPERTIES ('skip.header.line.count' = '1');

CREATE EXTERNAL TABLE IF NOT EXISTS ref_services (
  service_name  STRING,
  app_id        STRING,
  endpoint      STRING,
  audience      STRING,
  criticality   STRING
)
COMMENT 'Services et endpoints par application'
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '${hivevar:base_path}/reference/services'
TBLPROPERTIES ('skip.header.line.count' = '1');

CREATE EXTERNAL TABLE IF NOT EXISTS ref_sla_contracts (
  app_id               STRING,
  sla_ms               INT,
  availability_target  DOUBLE,
  rto_minutes          INT,
  rpo_minutes          INT
)
COMMENT 'Objectifs SLA, disponibilité, RTO et RPO'
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '${hivevar:base_path}/reference/sla_contracts'
TBLPROPERTIES ('skip.header.line.count' = '1');

CREATE EXTERNAL TABLE IF NOT EXISTS ref_deployments (
  deployment_id  STRING,
  app_id         STRING,
  build_version  STRING,
  deployed_at    STRING,
  strategy       STRING
)
COMMENT 'Versions et stratégies de déploiement (deployed_at au format ISO)'
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '${hivevar:base_path}/reference/deployments'
TBLPROPERTIES ('skip.header.line.count' = '1');
