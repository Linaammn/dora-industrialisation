-- Q6 - Les partitions Hive correspondent aux dossiers HDFS
--
-- À comparer avec : hdfs dfs -ls <base_path>/processed/events
USE ${hivevar:db};

SHOW PARTITIONS processed_events;

-- Le champ "Location" de la partition pointe sur le dossier HDFS event_date=...
DESCRIBE FORMATTED processed_events PARTITION (event_date = '2026-01-15');

-- Même vérification sur la zone raw.
DESCRIBE FORMATTED raw_application_logs PARTITION (year = '2026', month = '01', day = '15');

-- Les tables sont bien EXTERNES (Table Type: EXTERNAL_TABLE).
DESCRIBE FORMATTED processed_events;
