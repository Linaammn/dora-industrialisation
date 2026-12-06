-- Q2 - Applications les plus en erreur (production, période complète)
USE ${hivevar:db};

-- Erreurs serveur (5xx) = indisponibilité ; erreurs client (4xx) à part.
SELECT app_id, app_name, team_name, criticality,
       SUM(event_count)                                          AS events,
       SUM(server_error_count)                                   AS server_errors,
       ROUND(SUM(server_error_count) / SUM(event_count) * 100, 2) AS server_error_pct,
       SUM(client_error_count)                                   AS client_errors,
       ROUND(SUM(client_error_count) / SUM(event_count) * 100, 2) AS client_error_pct
FROM processed_daily_app_metrics
WHERE environment = 'prod'
GROUP BY app_id, app_name, team_name, criticality
ORDER BY server_error_pct DESC
LIMIT 12;

-- Détail par code d'erreur sur une semaine, depuis les événements
-- (filtre sur la partition event_date : 7 dossiers lus sur 90).
SELECT app_id, error_code, COUNT(*) AS occurrences
FROM processed_events
WHERE event_date BETWEEN '2026-01-12' AND '2026-01-18'
  AND is_prod AND is_server_error
GROUP BY app_id, error_code
ORDER BY occurrences DESC
LIMIT 20;
