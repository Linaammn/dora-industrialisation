#!/usr/bin/env bash
# =============================================================================
# Lance le pipeline Spark sur YARN.
#
# Usage : ./scripts/10_lancer_spark.sh                         toutes les dates
#         ./scripts/10_lancer_spark.sh 2026-01-15 2026-01-15   une seule journée
# =============================================================================
set -euo pipefail
source "$(dirname "$0")/../conf/env.sh"

START_DATE="${1:-}"
END_DATE="${2:-${START_DATE}}"

# Le code réutilisable (src/dora_pipeline) est envoyé aux exécuteurs sous forme
# d'archive zip (--py-files), comme dans l'exemple du TP05.
BUILD_DIR="${PROJECT_DIR}/spark/build"
mkdir -p "${BUILD_DIR}"
(cd "${PROJECT_DIR}/spark/src" && rm -f "${BUILD_DIR}/dora_pipeline.zip" \
  && python3 -m zipfile -c "${BUILD_DIR}/dora_pipeline.zip" dora_pipeline)

DATE_ARGS=()
[ -n "${START_DATE}" ] && DATE_ARGS+=(--start-date "${START_DATE}" --end-date "${END_DATE}")

LOG_FILE="${BUILD_DIR}/spark_$(date +%Y%m%d_%H%M%S).log"
echo "[spark] journal complet : ${LOG_FILE}"

set +e
spark-submit \
  --master "${SPARK_MASTER}" \
  --deploy-mode client \
  --name "dora-industrialisation" \
  --num-executors "${SPARK_NUM_EXECUTORS}" \
  --executor-memory "${SPARK_EXECUTOR_MEMORY}" \
  --executor-cores "${SPARK_EXECUTOR_CORES}" \
  --driver-memory "${SPARK_DRIVER_MEMORY}" \
  --py-files "${BUILD_DIR}/dora_pipeline.zip" \
  "${PROJECT_DIR}/spark/jobs/dora_pipeline_job.py" \
  --base-path "${BASE_PATH}" \
  --shuffle-partitions "${SPARK_SHUFFLE_PARTITIONS}" \
  ${DATE_ARGS[@]+"${DATE_ARGS[@]}"} 2>&1 | tee "${LOG_FILE}" | grep --line-buffered -E '^\[dora\]|Exception|Error'
# Code retour de spark-submit (et non de tee ou grep).
status="${PIPESTATUS[0]}"
set -e
[ "${status}" -eq 0 ] || echo "[spark] échec (code ${status}), voir ${LOG_FILE}" >&2
exit "${status}"
