#!/usr/bin/env bash
# =============================================================================
# Crée la base et toutes les tables externes Hive, puis enregistre les
# partitions (MSCK REPAIR). Sans risque à relancer (IF NOT EXISTS).
# =============================================================================
set -euo pipefail
source "$(dirname "$0")/../conf/env.sh"

HIVE_VARS=(--hivevar "db=${HIVE_DB}" --hivevar "db_location=${HIVE_DB_LOCATION}" --hivevar "base_path=${BASE_PATH}")

for sql in "${PROJECT_DIR}"/hive/ddl/*.sql; do
  echo "[hive] ${sql##*/}"
  beeline -u "${BEELINE_URL}" -n "${DATALAKE_USER}" --silent=true --showHeader=true \
    "${HIVE_VARS[@]}" -f "${sql}"
done
