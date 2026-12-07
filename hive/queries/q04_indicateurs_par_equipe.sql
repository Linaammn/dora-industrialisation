-- Q4 : indicateurs par équipe, en production
USE dora;

SELECT team_name,
       SUM(event_count) AS nb_appels,
       ROUND(SUM(server_error_count) * 100 / SUM(event_count), 2) AS pourcentage_erreurs,
       ROUND(SUM(sla_breach_count) * 100 / SUM(event_count), 2)   AS pourcentage_depassements
FROM processed_daily_app_metrics
WHERE environment = 'prod'
GROUP BY team_name
ORDER BY pourcentage_erreurs DESC;
