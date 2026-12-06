-- Q4 - Indicateurs par équipe
USE ${hivevar:db};

-- Jointures : on désactive la conversion automatique en « map join ».
-- Hive chargerait les petites tables dans une tâche locale (MapredLocalTask)
-- qui échoue faute de mémoire dans le conteneur Docker. La jointure se fait
-- alors de façon classique dans le job MapReduce (un peu plus lente, mais fiable).
SET hive.auto.convert.join=false;

-- a) Synthèse de production par équipe, rapprochée du budget run.
SELECT team_name, budget_domain, application_count, prod_event_count,
       ROUND(prod_server_error_rate * 100, 2) AS server_error_pct,
       ROUND(prod_sla_breach_rate * 100, 2)   AS sla_breach_pct,
       incident_count, critical_incident_count,
       run_budget, run_budget_period, run_cost_per_1k_events, incidents_per_100k_run_budget
FROM processed_team_budget_kpis
ORDER BY incidents_per_100k_run_budget DESC;

-- b) Évolution mensuelle par équipe (production).
SELECT team_name, SUBSTR(event_date, 1, 7) AS month,
       SUM(event_count)                                            AS events,
       ROUND(SUM(server_error_count) / SUM(event_count) * 100, 2)  AS server_error_pct,
       ROUND(SUM(sla_breach_count) / SUM(event_count) * 100, 2)    AS sla_breach_pct,
       MAX(p95_response_time_ms)                                   AS worst_daily_p95_ms
FROM processed_daily_team_metrics
WHERE environment = 'prod'
GROUP BY team_name, SUBSTR(event_date, 1, 7)
ORDER BY team_name, month;

-- c) Jointure Hive entre référentiels : équipe -> applications -> SLA.
SELECT t.team_name, a.app_id, a.criticality, s.sla_ms, s.availability_target, s.rto_minutes
FROM ref_teams t
JOIN ref_applications a ON a.team_id = t.team_id
JOIN ref_sla_contracts s ON s.app_id = a.app_id
ORDER BY t.team_name, a.app_id;
