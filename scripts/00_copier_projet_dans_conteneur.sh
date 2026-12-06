#!/usr/bin/env bash
# =============================================================================
# À lancer SUR LE MAC (pas dans le conteneur).
# Copie le projet et les données dans le conteneur tp-hadoop, qui ne voit pas
# les fichiers du Mac.
#
# Usage : ./scripts/00_copier_projet_dans_conteneur.sh [chemin/vers/datalake]
#   chemin par défaut du datalake : ../big-data/tp/08-dora-industrialisation/datalake
# =============================================================================
set -euo pipefail

CONTAINER="${CONTAINER:-tp-hadoop}"
PROJECT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
DATALAKE_SRC="${1:-${PROJECT_DIR}/../big-data/tp/08-dora-industrialisation/datalake}"

echo "[copie] projet -> ${CONTAINER}:/home/hadoop/dora-industrialisation"
docker exec "${CONTAINER}" rm -rf /home/hadoop/dora-industrialisation
docker cp "${PROJECT_DIR}" "${CONTAINER}:/home/hadoop/dora-industrialisation"

if [ -d "${DATALAKE_SRC}" ]; then
  echo "[copie] données -> ${CONTAINER}:/tmp/datalake"
  docker exec "${CONTAINER}" rm -rf /tmp/datalake
  docker cp "${DATALAKE_SRC}" "${CONTAINER}:/tmp/datalake"
else
  echo "[copie] ${DATALAKE_SRC} introuvable : données non copiées (déjà dans HDFS ?)"
fi

docker exec -u root "${CONTAINER}" bash -c \
  "chown -R hadoop:hadoop /home/hadoop/dora-industrialisation; [ -d /tmp/datalake ] && chown -R hadoop:hadoop /tmp/datalake; find /home/hadoop/dora-industrialisation /tmp/datalake -name '.DS_Store' -delete 2>/dev/null; chmod +x /home/hadoop/dora-industrialisation/scripts/*.sh"

echo "[copie] terminé. Ensuite :"
echo "  docker exec -it --user hadoop ${CONTAINER} bash"
echo "  cd ~/dora-industrialisation && ./scripts/run_all.sh"
