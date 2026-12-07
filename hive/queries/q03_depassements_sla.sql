-- Q3 : dépassements de SLA (appels plus lents que le temps promis), en production
USE dora;

SELECT app_id,
       SUM(event_count)      AS nb_appels,
       SUM(sla_breach_count) AS nb_depassements,
       ROUND(SUM(sla_breach_count) * 100 / SUM(event_count), 2) AS pourcentage_depassements
FROM processed_daily_app_metrics
WHERE environment = 'prod'
GROUP BY app_id
ORDER BY pourcentage_depassements DESC;
