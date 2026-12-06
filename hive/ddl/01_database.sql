-- =============================================================================
-- 01 - Base Hive du projet
-- Variables (passées par scripts/20_hive_create_tables.sh) :
--   ${hivevar:db}          nom de la base, ex. dora_hadoop
--   ${hivevar:db_location} dossier HDFS de la base, ex. /user/hadoop/hive/dora_hadoop.db
--   ${hivevar:base_path}   racine du Data Lake, ex. /user/hadoop/datalake
--
-- Toutes les tables sont EXTERNES : Hive ne stocke que la description
-- (schéma + emplacement). Les fichiers restent dans le Data Lake. Un DROP TABLE
-- supprime la description, jamais les données de raw/reference/processed/audit.
-- =============================================================================

CREATE DATABASE IF NOT EXISTS ${hivevar:db}
COMMENT 'Projet DORA industrialisation - tables externes sur le Data Lake HDFS'
LOCATION '${hivevar:db_location}';

USE ${hivevar:db};
