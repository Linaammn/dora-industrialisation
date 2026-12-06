-- Q1 - Volume d'événements par jour
USE ${hivevar:db};

-- Jointures : on désactive la conversion automatique en « map join ».
-- Hive chargerait les petites tables dans une tâche locale (MapredLocalTask)
-- qui échoue faute de mémoire dans le conteneur Docker. La jointure se fait
-- alors de façon classique dans le job MapReduce (un peu plus lente, mais fiable).
SET hive.auto.convert.join=false;

-- a) Volume valide par jour et environnement, depuis la table d'indicateurs
--    (2 160 lignes : réponse quasi immédiate, aucun scan des 900 000 événements).
SELECT event_date,
       SUM(event_count)                                          AS events,
       SUM(CASE WHEN environment = 'prod' THEN event_count END)  AS prod_events,
       SUM(server_error_count)                                   AS server_errors
FROM processed_daily_app_metrics
GROUP BY event_date
ORDER BY event_date;

-- b) Rapprochement brut / valide / rejeté pour un mois : chaque ligne brute
--    doit se retrouver soit dans processed_events, soit dans audit_rejects.
--    Les trois sous-requêtes filtrent sur les colonnes de partition.
SELECT r.jour, r.lignes_brutes, COALESCE(p.lignes_valides, 0) AS lignes_valides,
       COALESCE(j.lignes_rejetees, 0) AS lignes_rejetees,
       r.lignes_brutes - COALESCE(p.lignes_valides, 0) - COALESCE(j.lignes_rejetees, 0) AS ecart
FROM (SELECT CONCAT(year, '-', month, '-', day) AS jour, COUNT(*) AS lignes_brutes
      FROM raw_application_logs
      WHERE year = '2026' AND month = '01'
        AND event_id <> 'event_id'   -- sécurité : exclut l'en-tête CSV si le moteur ignore skip.header.line.count
      GROUP BY CONCAT(year, '-', month, '-', day)) r
LEFT JOIN (SELECT event_date AS jour, COUNT(*) AS lignes_valides
           FROM processed_events WHERE event_date LIKE '2026-01-%'
           GROUP BY event_date) p ON r.jour = p.jour
LEFT JOIN (SELECT source_date AS jour, COUNT(*) AS lignes_rejetees
           FROM audit_rejects WHERE source_date LIKE '2026-01-%'
           GROUP BY source_date) j ON r.jour = j.jour
ORDER BY r.jour;
