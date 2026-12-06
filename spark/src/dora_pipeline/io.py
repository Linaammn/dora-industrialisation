"""Lectures et écritures HDFS.

Toutes les entrées/sorties passent par ce module : les autres modules ne
manipulent que des DataFrames. Cela permet de tester les règles métier sans
HDFS (voir spark/tests).
"""

import json

from pyspark.sql import functions as F

from dora_pipeline import schemas
from dora_pipeline.config import Paths


# --------------------------------------------------------------------------
# Lectures
# --------------------------------------------------------------------------

def read_raw_logs(spark, paths: Paths, start_date=None, end_date=None):
    """Lit les logs bruts CSV en STRING, avec filtrage par partition.

    - Le filtre sur year/month/day porte uniquement sur des colonnes de
      partition : Spark ne liste et ne lit que les dossiers concernés
      (partition pruning), il n'ouvre pas les 90 fichiers.
    - mode=PERMISSIVE + columnNameOfCorruptRecord : une ligne mal formée
      (mauvais nombre de colonnes) n'arrête pas le job, elle est conservée
      dans _corrupt_record puis rejetée par quality.py.
    """
    df = (
        spark.read
        .option("header", True)
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", schemas.CORRUPT_RECORD_COLUMN)
        .schema(schemas.RAW_LOG_SCHEMA)
        .csv(paths.raw_logs)
    )

    # Date de la partition HDFS d'origine (dossier year=/month=/day=).
    source_date = F.concat_ws("-", F.col("year"), F.col("month"), F.col("day"))
    if start_date:
        df = df.filter(source_date >= F.lit(start_date))
    if end_date:
        df = df.filter(source_date <= F.lit(end_date))

    return (
        df
        .withColumn("source_date", source_date)
        .withColumn("source_file", F.input_file_name())
        .drop("year", "month", "day")
    )


def _read_reference_csv(spark, path, schema):
    return spark.read.option("header", True).schema(schema).csv(path)


def read_references(spark, paths: Paths):
    """Charge les 6 référentiels. Ils sont minuscules (< 50 lignes) : ils
    seront diffusés à tous les exécuteurs (broadcast join)."""
    deployments = (
        _read_reference_csv(spark, paths.reference("deployments"), schemas.DEPLOYMENTS_SCHEMA)
        .withColumn("deployed_at", F.to_timestamp("deployed_at", "yyyy-MM-dd'T'HH:mm:ss"))
    )
    return {
        "applications": _read_reference_csv(spark, paths.reference("applications"), schemas.APPLICATIONS_SCHEMA),
        "teams": _read_reference_csv(spark, paths.reference("teams"), schemas.TEAMS_SCHEMA),
        "team_budgets": _read_reference_csv(spark, paths.reference("team_budgets"), schemas.TEAM_BUDGETS_SCHEMA),
        "services": _read_reference_csv(spark, paths.reference("services"), schemas.SERVICES_SCHEMA),
        "sla_contracts": _read_reference_csv(spark, paths.reference("sla_contracts"), schemas.SLA_CONTRACTS_SCHEMA),
        "deployments": deployments,
    }


def read_parquet(spark, path):
    return spark.read.parquet(path)


# --------------------------------------------------------------------------
# Écritures
# --------------------------------------------------------------------------

def write_partitioned_by_date(df, path, partition_column, sort_columns=()):
    """Écrit un dataset partitionné par date, avec UN fichier par date.

    repartition(partition_column) envoie toutes les lignes d'une même date
    dans la même tâche Spark : chaque dossier date=... reçoit donc un seul
    fichier Parquet au lieu d'un fichier par tâche (problème des petits
    fichiers sur HDFS).

    Le mode overwrite est combiné à partitionOverwriteMode=dynamic (réglé
    dans la SparkSession) : seules les dates présentes dans df sont
    remplacées, les autres dates déjà produites sont conservées. Relancer le
    job sur un jour ne détruit pas les 89 autres.
    """
    (
        df.repartition(partition_column)
        .sortWithinPartitions(partition_column, *sort_columns)
        .write
        .mode("overwrite")
        .partitionBy(partition_column)
        .parquet(path)
    )


def write_single_file(df, path, mode="overwrite"):
    """Petites tables (indicateurs, incidents, audit) : un seul fichier."""
    df.coalesce(1).write.mode(mode).parquet(path)


# --------------------------------------------------------------------------
# Accès direct au système de fichiers (via l'API Hadoop de la JVM)
# --------------------------------------------------------------------------

def _fs_and_path(spark, path):
    jvm = spark._jvm
    hadoop_path = jvm.org.apache.hadoop.fs.Path(path)
    fs = hadoop_path.getFileSystem(spark._jsc.hadoopConfiguration())
    return fs, hadoop_path


def count_data_files(spark, path):
    """Nombre de fichiers de données (hors _SUCCESS) sous un chemin."""
    fs, hadoop_path = _fs_and_path(spark, path)
    if not fs.exists(hadoop_path):
        return 0
    files = fs.listFiles(hadoop_path, True)
    count = 0
    while files.hasNext():
        name = files.next().getPath().getName()
        if not name.startswith("_") and not name.startswith("."):
            count += 1
    return count


def write_text_file(spark, path, content):
    """Écrit un petit fichier texte (le résumé JSON d'exécution)."""
    fs, hadoop_path = _fs_and_path(spark, path)
    stream = fs.create(hadoop_path, True)
    try:
        stream.write(bytearray(content, "utf-8"))
    finally:
        stream.close()


def write_json_file(spark, path, payload):
    write_text_file(spark, path, json.dumps(payload, indent=2, ensure_ascii=False, default=str))
