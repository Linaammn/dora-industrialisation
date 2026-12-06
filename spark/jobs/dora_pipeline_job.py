"""Point d'entrée du pipeline DORA (exécuté avec spark-submit).

Étapes :
  1. lecture des logs bruts (filtrés par partition) et des référentiels ;
  2. typage explicite, enrichissement, contrôles qualité ;
  3. écriture des événements valides (processed/events) et des rejets (audit/rejects) ;
  4. calcul des indicateurs et des incidents à partir de processed/events ;
  5. écriture du résumé d'exécution et des résultats de contrôle (audit).

Exemples :
  # toutes les dates
  spark-submit --py-files dora_pipeline.zip jobs/dora_pipeline_job.py --base-path /user/hadoop/datalake
  # une seule journée (seule cette partition est réécrite)
  spark-submit ... --base-path /user/hadoop/datalake --start-date 2026-01-15 --end-date 2026-01-15
"""

import argparse
import sys
import time
from datetime import datetime

from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from dora_pipeline import audit, io, metrics, quality, transforms
from dora_pipeline.config import Paths
from dora_pipeline.incidents import detect_incidents


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="Pipeline Spark DORA - industrialisation")
    parser.add_argument("--base-path", required=True, help="Racine du Data Lake, ex. /user/hadoop/datalake")
    parser.add_argument("--start-date", help="Première date traitée (YYYY-MM-DD). Défaut : toutes")
    parser.add_argument("--end-date", help="Dernière date traitée (YYYY-MM-DD). Défaut : toutes")
    parser.add_argument("--shuffle-partitions", type=int, default=24,
                        help="Partitions Spark après un shuffle (24 suffit pour ~1 M de lignes)")
    parser.add_argument("--run-id", help="Identifiant d'exécution (généré si absent)")
    return parser.parse_args(argv)


def build_spark(shuffle_partitions):
    return (
        SparkSession.builder
        .appName("dora-industrialisation-pipeline")
        # Ne réécrire que les partitions (dates) présentes dans les données traitées.
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        # 200 partitions par défaut : bien trop pour ~1 M de lignes (beaucoup de petites tâches).
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        # Adaptive Query Execution : fusionne les partitions trop petites après un shuffle.
        .config("spark.sql.adaptive.enabled", "true")
        # Garder year/month/day en texte ("01" et non 1) lors de la découverte des partitions.
        .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
        # Conversion invalide -> NULL (détectée ensuite par les règles qualité) plutôt qu'une exception.
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .getOrCreate()
    )


def main(argv=None):
    args = parse_args(argv)
    run_id = args.run_id or audit.new_run_id()
    spark = build_spark(args.shuffle_partitions)
    paths = Paths(args.base_path.rstrip("/"))
    try:
        return run(spark, args, run_id, paths)
    except Exception as error:
        # Même un échec laisse une trace dans la zone audit.
        report = {
            "run_id": run_id, "status": "FAILED",
            "failed_at": datetime.now().isoformat(timespec="seconds"),
            "parameters": vars(args), "error": repr(error),
        }
        try:
            io.write_json_file(spark, paths.run_report(run_id), report)
        finally:
            print(f"[dora] ECHEC run_id={run_id} : {error!r}")
        raise
    finally:
        spark.stop()


def run(spark, args, run_id, paths):
    started = time.time()
    started_at = datetime.now().isoformat(timespec="seconds")
    spark.sparkContext.setJobDescription(f"DORA run {run_id}")
    print(f"[dora] run_id={run_id} base_path={paths.base} dates={args.start_date or '*'}..{args.end_date or '*'}")

    # 1. Lecture -------------------------------------------------------------
    refs = io.read_references(spark, paths)
    raw = io.read_raw_logs(spark, paths, args.start_date, args.end_date)

    # 2. Typage, enrichissement, qualité ------------------------------------
    checked = (
        raw
        .transform(transforms.add_typed_columns)
        .transform(lambda df: transforms.join_references(df, refs))
        .transform(transforms.add_derived_columns)
        .transform(quality.add_rejection_reason)
        .transform(quality.add_quality_flags)
        .withColumn("run_id", F.lit(run_id))
    )
    # Le DataFrame contrôlé est utilisé 4 fois (valides, rejets, comptages) :
    # on le garde en cache plutôt que de relire et reparser les CSV à chaque fois.
    checked.persist(StorageLevel.MEMORY_AND_DISK)

    valid = checked.filter(F.col("rejection_reason").isNull())
    rejected = checked.filter(F.col("rejection_reason").isNotNull())

    # 3. Écritures événements + rejets ---------------------------------------
    io.write_partitioned_by_date(
        valid.select(*transforms.processed_event_columns()),
        paths.events, "event_date", sort_columns=("app_id", "event_ts"),
    )
    io.write_partitioned_by_date(
        rejected.select(*quality.REJECT_COLUMNS).withColumnRenamed("_corrupt_record", "raw_line"),
        paths.rejects, "source_date",
    )

    counts_by_reason = dict.fromkeys(quality.BLOCKING_RULES, 0)
    counts_by_reason.update({r["rejection_reason"]: r["count"]
                             for r in rejected.groupBy("rejection_reason").count().collect()})
    totals = checked.agg(
        F.count("*").alias("input_rows"),
        F.countDistinct("source_date").alias("processed_dates"),
        F.sum(F.when(F.col("rejection_reason").isNull() & (F.col("quality_flag_count") > 0), 1)
              .otherwise(0)).alias("rows_with_warnings"),
    ).collect()[0]
    warning_counts = quality.warning_counts(valid)
    checked.unpersist()

    input_rows = int(totals["input_rows"])
    rejected_rows = int(sum(counts_by_reason.values()))
    valid_rows = input_rows - rejected_rows

    # 4. Indicateurs et incidents (sur TOUTES les dates déjà traitées) -------
    events = io.read_parquet(spark, paths.events)
    incidents = detect_incidents(events, paths.events, run_id)
    io.write_single_file(incidents, paths.incidents)
    incidents = io.read_parquet(spark, paths.incidents)

    io.write_single_file(metrics.build_daily_app_metrics(events), paths.daily_app_metrics)
    io.write_single_file(metrics.build_daily_team_metrics(events), paths.daily_team_metrics)
    io.write_single_file(metrics.build_deployment_metrics(events), paths.deployment_metrics)
    io.write_single_file(
        metrics.build_team_budget_kpis(events, incidents, refs["team_budgets"]), paths.team_budget_kpis,
    )
    incident_count = incidents.count()

    # Contrôle global : journées dont le contenu est la copie d'une autre.
    io.write_single_file(quality.detect_replayed_days(events), paths.replayed_days)
    replayed = io.read_parquet(spark, paths.replayed_days)
    replay_stats = replayed.agg(
        F.count("*").alias("days"),
        F.sum(F.col("is_replay").cast("int")).alias("replayed_days"),
        F.countDistinct("day_fingerprint").alias("distinct_days"),
        F.sum(F.when(F.col("is_replay"), F.col("event_count")).otherwise(0)).alias("replayed_events"),
        F.sum("event_count").alias("events"),
    ).collect()[0]

    # 5. Audit ---------------------------------------------------------------
    summary = {
        "run_id": run_id,
        "status": "SUCCESS",
        "started_at": started_at,
        "finished_at": datetime.now().isoformat(timespec="seconds"),
        "duration_seconds": round(time.time() - started, 1),
        "spark_application_id": spark.sparkContext.applicationId,
        "parameters": {
            "base_path": paths.base,
            "start_date": args.start_date,
            "end_date": args.end_date,
            "shuffle_partitions": args.shuffle_partitions,
        },
        "counts": {
            "processed_dates": int(totals["processed_dates"]),
            "input_rows": input_rows,
            "valid_rows": valid_rows,
            "rejected_rows": rejected_rows,
            "reject_ratio": round(rejected_rows / input_rows, 6) if input_rows else 0.0,
            "rows_with_warnings": int(totals["rows_with_warnings"]),
            "incidents": incident_count,
            "replayed_days": int(replay_stats["replayed_days"] or 0),
            "distinct_day_contents": int(replay_stats["distinct_days"] or 0),
        },
        "rejects_by_reason": counts_by_reason,
        "warnings_by_rule": warning_counts,
        "output_files": {
            "events": io.count_data_files(spark, paths.events),
            "rejects": io.count_data_files(spark, paths.rejects),
            "incidents": io.count_data_files(spark, paths.incidents),
            "daily_app_metrics": io.count_data_files(spark, paths.daily_app_metrics),
        },
        "outputs": {
            "events": paths.events,
            "rejects": paths.rejects,
            "incidents": paths.incidents,
            "daily_app_metrics": paths.daily_app_metrics,
            "daily_team_metrics": paths.daily_team_metrics,
            "team_budget_kpis": paths.team_budget_kpis,
            "deployment_metrics": paths.deployment_metrics,
            "replayed_days": paths.replayed_days,
        },
        "report_path": paths.run_report(run_id),
    }

    io.write_json_file(spark, paths.run_report(run_id), summary)
    io.write_single_file(spark.createDataFrame([audit.run_summary_row(summary)]), paths.run_summary, mode="append")
    io.write_single_file(
        spark.createDataFrame(audit.quality_check_rows(
            run_id, input_rows, valid_rows, counts_by_reason, warning_counts,
            {"REPLAYED_DAY_CONTENT": int(replay_stats["replayed_events"] or 0)},
            int(replay_stats["events"] or 0))),
        paths.quality_checks, mode="append",
    )

    print("[dora] ===== Résumé d'exécution =====")
    print(f"[dora] lignes lues      : {input_rows}")
    print(f"[dora] lignes valides   : {valid_rows}")
    print(f"[dora] lignes rejetées  : {rejected_rows} {counts_by_reason}")
    print(f"[dora] avertissements   : {warning_counts}")
    print(f"[dora] incidents        : {incident_count}")
    print(f"[dora] jours rejoués    : {summary['counts']['replayed_days']} "
          f"({summary['counts']['distinct_day_contents']} contenus distincts sur {replay_stats['days']} jours)")
    print(f"[dora] fichiers events  : {summary['output_files']['events']}")
    print(f"[dora] durée            : {summary['duration_seconds']} s")
    print(f"[dora] rapport          : {summary['report_path']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
