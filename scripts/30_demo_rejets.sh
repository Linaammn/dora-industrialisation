#!/usr/bin/env bash
# =============================================================================
# Démonstration des règles de rejet SANS toucher au vrai Data Lake.
#
# Le jeu fourni ne contient aucune ligne invalide. Ce script crée un Data Lake
# « bac à sable » séparé dans HDFS (<base>_demo_rejets) avec les référentiels
# et une journée volontairement corrompue (spark/tests/fixtures), lance le
# pipeline dessus, puis affiche les rejets.
# =============================================================================
set -euo pipefail
source "$(dirname "$0")/../conf/env.sh"

DEMO_BASE="${BASE_PATH}_demo_rejets"
FIXTURE="${PROJECT_DIR}/spark/tests/fixtures/mini_datalake"

hdfs dfs -rm -r -f -skipTrash "${DEMO_BASE}" >/dev/null
hdfs dfs -mkdir -p "${DEMO_BASE}"
hdfs dfs -put "${FIXTURE}/raw" "${FIXTURE}/reference" "${DEMO_BASE}/"

BASE_PATH="${DEMO_BASE}" SPARK_SHUFFLE_PARTITIONS=2 "$(dirname "$0")/10_lancer_spark.sh"

echo "[demo] rejets écrits dans ${DEMO_BASE}/audit/rejects :"
hdfs dfs -ls -R "${DEMO_BASE}/audit/rejects" | grep parquet || true
echo "[demo] rapport d'exécution :"
hdfs dfs -cat "${DEMO_BASE}/audit/runs/*/run_summary.json"
