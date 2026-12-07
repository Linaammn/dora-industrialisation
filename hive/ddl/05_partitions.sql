-- Hive ne voit pas tout seul les dossiers créés dans HDFS.
-- MSCK REPAIR TABLE ajoute chaque dossier cle=valeur comme une partition.
-- À relancer après chaque exécution de Spark.
USE dora;

MSCK REPAIR TABLE raw_application_logs;
MSCK REPAIR TABLE processed_events;
