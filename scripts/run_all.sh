#!/usr/bin/env bash
# =============================================================================
# Chaîne complète : chargement HDFS -> Spark -> tables Hive -> requêtes.
# À lancer dans le conteneur (ou sur la gateway du cluster), depuis le projet.
# =============================================================================
set -euo pipefail
DIR="$(dirname "$0")"

"${DIR}/01_charger_datalake_hdfs.sh" "$@"
"${DIR}/10_lancer_spark.sh"
"${DIR}/20_creer_tables_hive.sh"
"${DIR}/21_lancer_requetes_hive.sh"
