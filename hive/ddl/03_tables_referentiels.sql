-- Une table par référentiel (chaque fichier CSV est dans son propre dossier).
USE dora;

CREATE EXTERNAL TABLE IF NOT EXISTS ref_applications (
  app_id STRING, app_name STRING, team_id STRING, criticality STRING,
  runtime STRING, tier STRING, primary_region STRING
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
LOCATION '/user/hadoop/datalake/reference/applications'
TBLPROPERTIES ('skip.header.line.count' = '1');

CREATE EXTERNAL TABLE IF NOT EXISTS ref_teams (
  team_id STRING, team_name STRING, domain STRING, location STRING
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
LOCATION '/user/hadoop/datalake/reference/teams'
TBLPROPERTIES ('skip.header.line.count' = '1');

CREATE EXTERNAL TABLE IF NOT EXISTS ref_team_budgets (
  team_id STRING, budget_year INT, currency STRING, annual_budget DOUBLE,
  cloud_budget DOUBLE, run_budget DOUBLE, compliance_budget DOUBLE,
  run_budget_ratio DOUBLE, budget_domain STRING
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
LOCATION '/user/hadoop/datalake/reference/team_budgets'
TBLPROPERTIES ('skip.header.line.count' = '1');

CREATE EXTERNAL TABLE IF NOT EXISTS ref_services (
  service_name STRING, app_id STRING, endpoint STRING, audience STRING, criticality STRING
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
LOCATION '/user/hadoop/datalake/reference/services'
TBLPROPERTIES ('skip.header.line.count' = '1');

CREATE EXTERNAL TABLE IF NOT EXISTS ref_sla_contracts (
  app_id STRING, sla_ms INT, availability_target DOUBLE, rto_minutes INT, rpo_minutes INT
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
LOCATION '/user/hadoop/datalake/reference/sla_contracts'
TBLPROPERTIES ('skip.header.line.count' = '1');

CREATE EXTERNAL TABLE IF NOT EXISTS ref_deployments (
  deployment_id STRING, app_id STRING, build_version STRING, deployed_at STRING, strategy STRING
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
LOCATION '/user/hadoop/datalake/reference/deployments'
TBLPROPERTIES ('skip.header.line.count' = '1');
