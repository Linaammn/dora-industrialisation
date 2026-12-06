#!/usr/bin/env bash
# =============================================================================
# Dépose le datalake fourni dans HDFS en conservant son organisation, crée les
# zones processed et audit, puis protège raw et reference en lecture seule.
#
# Usage : ./scripts/01_charger_datalake_hdfs.sh [dossier_local_datalake]
#   Défaut : /tmp/datalake (copié par 00_copier_projet_dans_conteneur.sh)
#   Si raw existe déjà dans HDFS, le chargement est ignoré (pas d'écrasement).
# =============================================================================
set -euo pipefail
source "$(dirname "$0")/../conf/env.sh"

LOCAL_DATALAKE="${1:-/tmp/datalake}"

if hdfs dfs -test -d "${BASE_PATH}/raw/application_logs"; then
  echo "[hdfs] ${BASE_PATH}/raw existe déjà : chargement ignoré"
else
  [ -d "${LOCAL_DATALAKE}/raw" ] || { echo "[hdfs] ${LOCAL_DATALAKE}/raw introuvable" >&2; exit 1; }
  find "${LOCAL_DATALAKE}" -name '.DS_Store' -delete
  echo "[hdfs] ${LOCAL_DATALAKE} -> ${BASE_PATH}"
  hdfs dfs -mkdir -p "${BASE_PATH}"
  hdfs dfs -put "${LOCAL_DATALAKE}/raw" "${LOCAL_DATALAKE}/reference" "${BASE_PATH}/"
fi

hdfs dfs -mkdir -p "${BASE_PATH}/processed" "${BASE_PATH}/audit"

# Les données brutes ne doivent jamais être modifiées par les traitements :
# on retire le droit d'écriture (r-x) sur raw et reference.
hdfs dfs -chmod -R 555 "${BASE_PATH}/raw" "${BASE_PATH}/reference"

echo "[hdfs] contrôle :"
hdfs dfs -ls "${BASE_PATH}"
echo "fichiers de logs (attendu 90 dans Docker) : $(hdfs dfs -count "${BASE_PATH}/raw/application_logs" | awk '{print $2}')"
hdfs dfs -du -s -h "${BASE_PATH}/raw" "${BASE_PATH}/reference"
