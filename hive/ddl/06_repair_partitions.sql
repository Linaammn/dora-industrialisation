-- =============================================================================
-- 06 - Enregistrement des partitions
--
-- Spark et l'enseignant créent des dossiers dans HDFS, mais le metastore Hive
-- ne les connaît pas tant qu'on ne les déclare pas. MSCK REPAIR TABLE parcourt
-- le dossier de la table et ajoute chaque sous-dossier cle=valeur comme
-- partition. À relancer après chaque exécution Spark qui crée de nouvelles dates.
-- =============================================================================

USE ${hivevar:db};

MSCK REPAIR TABLE raw_application_logs;
MSCK REPAIR TABLE processed_events;
MSCK REPAIR TABLE audit_rejects;

SHOW PARTITIONS raw_application_logs;
SHOW PARTITIONS processed_events;
