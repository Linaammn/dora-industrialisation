-- Q7 - Audit : exécutions, contrôles qualité, rejets
USE ${hivevar:db};

-- Jointures : on désactive la conversion automatique en « map join ».
-- Hive chargerait les petites tables dans une tâche locale (MapredLocalTask)
-- qui échoue faute de mémoire dans le conteneur Docker. La jointure se fait
-- alors de façon classique dans le job MapReduce (un peu plus lente, mais fiable).
SET hive.auto.convert.join=false;

-- Historique des exécutions du pipeline.
SELECT run_id, status, started_at, duration_seconds, processed_dates,
       input_rows, valid_rows, rejected_rows, rows_with_warnings, incident_count,
       replayed_days, report_path
FROM audit_run_summary
ORDER BY started_at DESC;

-- Résultat de chaque règle lors de la dernière exécution.
SELECT q.rule_level, q.rule_name, q.impacted_rows, ROUND(q.impacted_ratio * 100, 2) AS pct, q.status
FROM audit_quality_checks q
JOIN (SELECT run_id FROM audit_run_summary ORDER BY started_at DESC LIMIT 1) last_run
  ON q.run_id = last_run.run_id
ORDER BY q.rule_level, q.impacted_rows DESC;

-- Rejets par motif (vide sur le jeu fourni, alimenté par la démo des rejets).
SELECT source_date, rejection_reason, COUNT(*) AS rejected
FROM audit_rejects
GROUP BY source_date, rejection_reason
ORDER BY source_date, rejected DESC;

-- Anomalie de données : événements citant un déploiement postérieur,
-- par application (un événement ne peut pas tourner sur une version future).
SELECT app_id, SUM(events_before_deployment) AS events_before_deployment,
       SUM(event_count) AS events,
       ROUND(SUM(events_before_deployment) / SUM(event_count) * 100, 1) AS pct
FROM processed_deployment_metrics
GROUP BY app_id
ORDER BY pct DESC;

-- Journées rejouées : seules 31 journées ont un contenu distinct sur 90.
SELECT original_date, COUNT(*) AS days_with_same_content,
       CONCAT_WS(' ', COLLECT_LIST(event_date)) AS dates
FROM audit_replayed_days
GROUP BY original_date
ORDER BY original_date;
