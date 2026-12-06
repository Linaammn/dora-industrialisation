-- Q5 - Requête filtrée par partition vs requête non filtrée
--
-- Comparer, dans le plan, la liste des partitions lues (input partitions)
-- puis le temps d'exécution affiché par beeline.
USE ${hivevar:db};

-- a) SANS filtre de partition : Hive doit lire les 90 dossiers event_date=...
EXPLAIN DEPENDENCY
SELECT app_id, COUNT(*) FROM processed_events WHERE app_id = 'payment-api' GROUP BY app_id;

-- b) AVEC filtre sur la colonne de partition : un seul dossier est lu.
EXPLAIN DEPENDENCY
SELECT app_id, COUNT(*) FROM processed_events
WHERE event_date = '2026-01-15' AND app_id = 'payment-api' GROUP BY app_id;

-- c) Exécution des deux requêtes (comparer les durées et les volumes lus
--    dans les compteurs du job MapReduce / l'interface YARN).
SELECT app_id, COUNT(*) AS events FROM processed_events
WHERE app_id = 'payment-api' GROUP BY app_id;

SELECT app_id, COUNT(*) AS events FROM processed_events
WHERE event_date = '2026-01-15' AND app_id = 'payment-api' GROUP BY app_id;

-- d) Même principe sur la zone raw (partitions year/month/day) :
EXPLAIN DEPENDENCY
SELECT COUNT(*) FROM raw_application_logs WHERE year = '2026' AND month = '02' AND day = '14';

-- e) Piège : un filtre sur une colonne NORMALE (event_date du CSV) ne permet
--    pas l'élagage, même si sa valeur est identique à celle de la partition.
EXPLAIN DEPENDENCY
SELECT COUNT(*) FROM raw_application_logs WHERE event_date = '2026-02-14';
