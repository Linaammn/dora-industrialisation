-- Q6 : les partitions Hive correspondent aux dossiers HDFS
USE dora;

-- Liste des partitions connues par Hive (à comparer avec : hdfs dfs -ls .../processed/events)
SHOW PARTITIONS processed_events;

-- La ligne "Location" donne le dossier HDFS de la partition.
DESCRIBE FORMATTED processed_events PARTITION (event_date = '2026-01-15');
