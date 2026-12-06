#!/usr/bin/env bash
# =============================================================================
# Configuration commune à tous les scripts.
# Docker  : rien à changer (utilisateur hadoop).
# Cluster : exporter DATALAKE_USER=<compte> et, si besoin, BEELINE_URL avant de
#           lancer les scripts, ou modifier les valeurs par défaut ci-dessous.
# =============================================================================

# Compte HDFS propriétaire du Data Lake (hadoop dans Docker).
export DATALAKE_USER="${DATALAKE_USER:-$(whoami)}"

# Racine du Data Lake dans HDFS.
export BASE_PATH="${BASE_PATH:-/user/${DATALAKE_USER}/datalake}"

# Base Hive du projet (une par utilisateur pour éviter les collisions sur le cluster).
export HIVE_DB="${HIVE_DB:-dora_${DATALAKE_USER//[^a-zA-Z0-9_]/_}}"
export HIVE_DB_LOCATION="${HIVE_DB_LOCATION:-/user/${DATALAKE_USER}/hive/${HIVE_DB}.db}"

# Connexion HiveServer2 (valeur du TP06 pour Docker).
export BEELINE_URL="${BEELINE_URL:-jdbc:hive2://localhost:10000/default;auth=noSasl}"

# Ressources Spark. Docker : YARN dispose de 2 Go au total
# (yarn.nodemanager.resource.memory-mb=2048) -> 1 exécuteur de 768 Mo
# + l'Application Master. Sur le cluster, augmenter ces valeurs.
export SPARK_MASTER="${SPARK_MASTER:-yarn}"
export SPARK_NUM_EXECUTORS="${SPARK_NUM_EXECUTORS:-1}"
export SPARK_EXECUTOR_MEMORY="${SPARK_EXECUTOR_MEMORY:-768m}"
export SPARK_EXECUTOR_CORES="${SPARK_EXECUTOR_CORES:-1}"
export SPARK_DRIVER_MEMORY="${SPARK_DRIVER_MEMORY:-768m}"
export SPARK_SHUFFLE_PARTITIONS="${SPARK_SHUFFLE_PARTITIONS:-24}"

# Racine du projet (dossier qui contient conf/, spark/, hive/...).
PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export PROJECT_DIR

echo "[conf] utilisateur=${DATALAKE_USER} base_path=${BASE_PATH} hive_db=${HIVE_DB}"
