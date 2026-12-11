#!/usr/bin/env bash
# =============================================================================
# Lancement du projet DORA sur le cluster Hadoop de l'école (gateway).
#
# Même chaîne que dans Docker (README, section 7), adaptée au cluster partagé :
#   - HDFS : /user/<compte>/datalake au lieu de /user/hadoop/datalake ;
#   - Hive : base dora_adele_anis_lina (le metastore est partagé entre tous les groupes) ;
#   - HBase : namespace dora_adele_anis_lina (même raison) ;
#   - Spark : soumis à YARN en mode cluster, file "students".
#
# Les scripts Hive et HBase d'origine ne sont pas modifiés : ce script en écrit
# une copie adaptée dans build/cluster/, puis lance cette copie.
#
# Utilisation, depuis la racine du projet, sur la gateway :
#   bash cluster/lancer_cluster.sh verifier    # HDFS, YARN, Hive, HBase répondent ?
#   bash cluster/lancer_cluster.sh donnees     # charge datalake/ dans HDFS (une fois)
#   bash cluster/lancer_cluster.sh spark       # pipeline Spark (~1-2 min)
#   bash cluster/lancer_cluster.sh hive        # crée la base et les tables Hive
#   bash cluster/lancer_cluster.sh requetes    # lance les 6 requêtes (~5 min)
#   bash cluster/lancer_cluster.sh hbase       # export + création + chargement HBase
#   bash cluster/lancer_cluster.sh consulter   # requêtes HBase
#   bash cluster/lancer_cluster.sh demo        # démonstration des rejets
#   bash cluster/lancer_cluster.sh tout        # tout, dans l'ordre (sauf demo)
#   bash cluster/lancer_cluster.sh nettoyer    # repart de zéro (raw et reference gardés)
#
# Variables facultatives :
#   SOURCE=/chemin/vers/datalake   dossier local contenant raw/ et reference/
#   SOURCE=hdfs:///datalake        ou un dossier HDFS déjà présent sur le cluster
#   MODE=client                    pour voir la sortie Spark en direct (démo)
# =============================================================================
# --- Environnement de la gateway --------------------------------------------
for f in /etc/profile.d/hadoop.sh /etc/profile.d/spark.sh /etc/profile.d/hive.sh /etc/profile.d/hbase.sh; do
  # shellcheck disable=SC1090
  if [ -f "$f" ]; then source "$f"; fi
done
set -euo pipefail

PROJET="$(cd "$(dirname "$0")/.." && pwd)"
cd "$PROJET"

COMPTE="$(whoami)"                                  # ex. cuisenier.adele
GROUPE="${GROUPE:-adele_anis_lina}"                # Adèle Cuisenier, Anis Daly, Lina Mimouni
NOM="dora_$GROUPE"                                  # base Hive et namespace HBase du groupe
BASE="/user/$COMPTE/datalake"                       # racine du Data Lake
DEMO="/user/$COMPTE/datalake_demo"
BUILD="$PROJET/build/cluster"
JDBC="jdbc:hive2://localhost:10000/default;auth=noSasl"
MODE="${MODE:-cluster}"

SPARK_OPTS=(--master yarn --deploy-mode "$MODE" --queue students
            --num-executors 3 --executor-cores 1 --executor-memory 1g --driver-memory 1g
            --conf spark.yarn.submit.waitAppCompletion=true)

titre() { printf '\n\033[1;34m==== %s ====\033[0m\n' "$*"; }
bl()    { beeline -u "$JDBC" -n "$COMPTE" --silent=true "$@"; }

echo "[cluster] groupe=Adèle Cuisenier, Anis Daly, Lina Mimouni"
echo "[cluster] compte=$COMPTE  hdfs=$BASE  hive/hbase=$NOM  spark=$MODE"

# --- Copie des scripts Hive/HBase adaptée au cluster --------------------------
preparer() {
  rm -rf "$BUILD" && mkdir -p "$BUILD/ddl" "$BUILD/queries"
  for f in hive/ddl/*.sql;     do adapter "$f" > "$BUILD/ddl/$(basename "$f")"; done
  for f in hive/queries/*.sql; do adapter "$f" > "$BUILD/queries/$(basename "$f")"; done
  adapter hbase/01_creer_tables.hbase > "$BUILD/01_creer_tables.hbase"
  adapter hbase/02_requetes.hbase     > "$BUILD/02_requetes.hbase"
}
adapter() {
  sed -e "s#/user/hadoop/#/user/$COMPTE/#g" \
      -e "s/\bdora;/$NOM;/g" \
      -e "s/'dora:/'$NOM:/g" \
      -e "s/'dora'/'$NOM'/g" "$1"
}

# --- Spark : soumission + récupération de la sortie du driver -----------------
lancer_spark() {   # $1 = programme, $2 = base HDFS, $3 = préfixe des lignes à garder
  local log; log="$(mktemp)"
  spark-submit "${SPARK_OPTS[@]}" "$1" "$2" > "$log" 2>&1 || { tail -40 "$log"; exit 1; }
  if [ "$MODE" = "client" ]; then
    grep "\[$3\]" "$log"
  else
    local app; app="$(grep -o 'application_[0-9]*_[0-9]*' "$log" | head -1)"
    echo "[cluster] application YARN : $app"
    # Les logs du driver sont agrégés par YARN quelques secondes après la fin.
    for _ in $(seq 1 12); do
      if yarn logs -applicationId "$app" -log_files stdout 2>/dev/null | grep "\[$3\]"; then
        break
      fi
      sleep 5
    done
  fi
  rm -f "$log"
}

# --- Étapes --------------------------------------------------------------------
verifier() {
  titre "HDFS"
  hdfs dfs -ls "/user/$COMPTE" >/dev/null && echo "OK  /user/$COMPTE"
  hdfs dfs -count -q -h "/user/$COMPTE"
  titre "YARN"
  yarn node -list 2>/dev/null | head -5 || true
  titre "Hive"
  bl -e 'SHOW DATABASES;' | head -5 || true
  titre "HBase"
  echo "status" | hbase shell -n 2>/dev/null | tail -2 || true
}

donnees() {
  titre "Chargement du Data Lake dans HDFS"
  local src="${SOURCE:-}"
  if [ -z "$src" ]; then
    if   [ -d "$PROJET/datalake/raw" ];                                 then src="$PROJET/datalake"
    elif [ -d "$HOME/big-data/tp/08-dora-industrialisation/datalake" ]; then src="$HOME/big-data/tp/08-dora-industrialisation/datalake"
    else
      echo "[cluster] récupération du jeu de données fourni (dépôt du cours)..."
      git clone --depth 1 https://github.com/elomedah/big-data.git "$HOME/big-data"
      src="$HOME/big-data/tp/08-dora-industrialisation/datalake"
    fi
  fi
  echo "[cluster] source : $src"

  hdfs dfs -mkdir -p "$BASE/processed" "$BASE/audit"
  if hdfs dfs -test -d "$BASE/raw"; then
    echo "[cluster] $BASE/raw existe déjà : rien à charger (lancer 'nettoyer_tout' pour recharger)."
  elif [[ "$src" == hdfs://* ]]; then
    hdfs dfs -cp "${src#hdfs://}/raw" "${src#hdfs://}/reference" "$BASE/"
  else
    hdfs dfs -put "$src/raw" "$src/reference" "$BASE/"
  fi
  # Zones brutes en lecture seule : Spark ne peut pas les écraser.
  hdfs dfs -chmod -R 555 "$BASE/raw" "$BASE/reference"
  hdfs dfs -ls "$BASE"
  echo "[cluster] fichiers de logs : $(hdfs dfs -ls -R "$BASE/raw/application_logs" | grep -c '\.csv$')"
  hdfs dfs -du -s -h "$BASE/raw" "$BASE/reference"
}

spark() {
  titre "Pipeline Spark sur YARN"
  lancer_spark spark/dora_pipeline.py "$BASE" dora
  hdfs dfs -count "$BASE/processed/events"
}

hive() {
  titre "Création de la base Hive $NOM"
  preparer
  for f in "$BUILD"/ddl/*.sql; do echo "-- $(basename "$f")"; bl -f "$f"; done
  bl -e "USE $NOM; SHOW TABLES;"
}

requetes() {
  titre "Requêtes Hive"
  preparer
  mkdir -p hive/resultats_cluster
  for f in "$BUILD"/queries/*.sql; do
    echo "-- $(basename "$f")"
    bl -f "$f" | tee "hive/resultats_cluster/$(basename "$f" .sql).txt"
  done
}

hbase_charger() {
  titre "HBase : préparation des 3 fichiers"
  preparer
  lancer_spark hbase/export_hbase.py "$BASE" hbase

  titre "HBase : namespace $NOM et tables"
  hbase shell -n "$BUILD/01_creer_tables.hbase"

  titre "HBase : chargement (ImportTsv sur YARN)"
  local D="$BASE/processed/hbase"
  hbase org.apache.hadoop.hbase.mapreduce.ImportTsv -Dimporttsv.separator=, \
    -Dmapreduce.job.queuename=students \
    -Dimporttsv.columns=HBASE_ROW_KEY,info:app_id,info:equipe,info:gravite,info:declencheur,info:heure,info:nb_appels,info:taux_erreur,info:taux_hors_sla,info:hdfs_path \
    "$NOM:incidents" "$D/incidents"
  hbase org.apache.hadoop.hbase.mapreduce.ImportTsv -Dimporttsv.separator=, \
    -Dmapreduce.job.queuename=students \
    -Dimporttsv.columns=HBASE_ROW_KEY,HBASE_TS_KEY,statut:date,statut:nb_appels,statut:taux_erreur,statut:taux_hors_sla,statut:disponibilite,statut:p95_ms \
    "$NOM:app_status" "$D/app_status"
  hbase org.apache.hadoop.hbase.mapreduce.ImportTsv -Dimporttsv.separator=, \
    -Dmapreduce.job.queuename=students \
    -Dimporttsv.columns=HBASE_ROW_KEY,appel:heure,appel:status_code,appel:temps_reponse_ms,appel:sla_ms,appel:equipe \
    "$NOM:sla_recent" "$D/sla_recent"
}

consulter() {
  titre "Consultations HBase"
  preparer
  hbase shell -n "$BUILD/02_requetes.hbase" | tee hbase/resultats_cluster.txt
}

demo() {
  titre "Démonstration des rejets (Data Lake séparé)"
  hdfs dfs -rm -r -f -skipTrash "$DEMO" >/dev/null 2>&1 || true
  hdfs dfs -mkdir -p "$DEMO"
  hdfs dfs -put demo/datalake_sale/raw demo/datalake_sale/reference "$DEMO/"
  lancer_spark spark/dora_pipeline.py "$DEMO" dora
}

nettoyer() {
  titre "Remise à zéro (raw et reference conservés)"
  preparer
  hbase shell -n <<FIN || true
disable '$NOM:incidents'
drop '$NOM:incidents'
disable '$NOM:app_status'
drop '$NOM:app_status'
disable '$NOM:sla_recent'
drop '$NOM:sla_recent'
drop_namespace '$NOM'
FIN
  bl -e "DROP DATABASE IF EXISTS $NOM CASCADE;" || true
  hdfs dfs -rm -r -f -skipTrash "$BASE/processed/*" "$BASE/audit/*" "$DEMO" || true
}

nettoyer_tout() {
  nettoyer
  hdfs dfs -chmod -R 755 "$BASE" || true
  hdfs dfs -rm -r -f -skipTrash "$BASE"
}

case "${1:-}" in
  verifier)      verifier ;;
  donnees)       donnees ;;
  spark)         spark ;;
  hive)          hive ;;
  requetes)      requetes ;;
  hbase)         hbase_charger ;;
  consulter)     consulter ;;
  demo)          demo ;;
  nettoyer)      nettoyer ;;
  nettoyer_tout) nettoyer_tout ;;
  tout)          donnees; spark; hive; requetes; hbase_charger; consulter ;;
  *) sed -n '2,30p' "$0"; exit 1 ;;
esac
