-- Q5 : requête filtrée par partition contre requête non filtrée
-- EXPLAIN DEPENDENCY affiche les partitions (dossiers) que Hive va lire.
USE dora;

-- Sans filtre sur la partition : Hive lit les 90 jours.
EXPLAIN DEPENDENCY
SELECT COUNT(*) FROM processed_events WHERE app_id = 'payment-api';

-- Avec filtre sur la partition event_date : Hive ne lit qu'un jour.
EXPLAIN DEPENDENCY
SELECT COUNT(*) FROM processed_events WHERE event_date = '2026-01-15' AND app_id = 'payment-api';

-- Les deux requêtes exécutées (comparer les temps affichés).
SELECT COUNT(*) FROM processed_events WHERE app_id = 'payment-api';
SELECT COUNT(*) FROM processed_events WHERE event_date = '2026-01-15' AND app_id = 'payment-api';
