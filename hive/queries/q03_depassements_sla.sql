-- Q3 - Dépassements de SLA
USE ${hivevar:db};

-- a) Part des appels au-dessus du temps de réponse contractuel, par application.
SELECT app_id, criticality, MAX(sla_ms) AS sla_ms,
       SUM(event_count)                                         AS events,
       SUM(sla_breach_count)                                    AS sla_breaches,
       ROUND(SUM(sla_breach_count) / SUM(event_count) * 100, 2) AS sla_breach_pct,
       MAX(p95_response_time_ms)                                AS worst_daily_p95_ms
FROM processed_daily_app_metrics
WHERE environment = 'prod'
GROUP BY app_id, criticality
ORDER BY sla_breach_pct DESC;

-- b) Objectif de disponibilité : nombre de jours où l'objectif contractuel
--    (99 % ou 99,5 %) n'est pas atteint en production.
SELECT app_id, MAX(availability_target) AS availability_target,
       ROUND(AVG(availability_pct), 2)  AS avg_availability_pct,
       SUM(CASE WHEN availability_target_met THEN 0 ELSE 1 END) AS days_below_target,
       COUNT(*)                         AS days
FROM processed_daily_app_metrics
WHERE environment = 'prod'
GROUP BY app_id
ORDER BY avg_availability_pct;

-- c) Les 20 incidents les plus graves détectés par Spark.
SELECT incident_id, window_start, app_id, incident_severity, trigger_rule,
       event_count, server_error_rate, sla_breach_rate, p95_response_time_ms, main_error_code
FROM processed_incidents
ORDER BY server_error_rate DESC, sla_breach_rate DESC
LIMIT 20;
