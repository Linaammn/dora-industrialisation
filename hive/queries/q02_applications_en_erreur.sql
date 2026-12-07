-- Q2 : applications les plus en erreur (code HTTP >= 500), en production
USE dora;

SELECT app_id,
       SUM(event_count)        AS nb_appels,
       SUM(server_error_count) AS nb_erreurs,
       ROUND(SUM(server_error_count) * 100 / SUM(event_count), 2) AS pourcentage_erreurs
FROM processed_daily_app_metrics
WHERE environment = 'prod'
GROUP BY app_id
ORDER BY pourcentage_erreurs DESC;
