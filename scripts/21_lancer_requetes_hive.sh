#!/usr/bin/env bash
# =============================================================================
# Exécute les requêtes d'analyse et enregistre les résultats dans
# hive/resultats/<requete>.txt (livrable « exemples de requêtes »).
#
# Usage : ./scripts/21_lancer_requetes_hive.sh            toutes les requêtes
#         ./scripts/21_lancer_requetes_hive.sh q03        une requête
# =============================================================================
set -euo pipefail
source "$(dirname "$0")/../conf/env.sh"

FILTER="${1:-q}"
OUT_DIR="${PROJECT_DIR}/hive/resultats"
mkdir -p "${OUT_DIR}"

FAILED=()
for sql in "${PROJECT_DIR}"/hive/queries/${FILTER}*.sql; do
  name="$(basename "${sql}" .sql)"
  echo "[hive] ${name} -> hive/resultats/${name}.txt"
  # Une requête en échec n'arrête pas les suivantes : on note l'échec et on continue.
  set +e
  beeline -u "${BEELINE_URL}" -n "${DATALAKE_USER}" --silent=true --showHeader=true \
    --outputformat=table --hivevar "db=${HIVE_DB}" -f "${sql}" 2>&1 \
    | grep -vE '^(SLF4J|WARN|INFO)' | cat -s | tee "${OUT_DIR}/${name}.txt"
  status="${PIPESTATUS[0]}"
  set -e
  [ "${status}" -eq 0 ] || FAILED+=("${name}")
done

if [ "${#FAILED[@]}" -gt 0 ]; then
  echo "[hive] requêtes en échec : ${FAILED[*]}" >&2
  exit 1
fi
echo "[hive] toutes les requêtes ont réussi"
