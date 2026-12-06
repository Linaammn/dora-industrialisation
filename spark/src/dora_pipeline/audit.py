"""Traces d'exécution : résumé de run et résultats des contrôles qualité.

Trois traces sont produites à chaque exécution :
  - audit/runs/run_id=<id>/run_summary.json : rapport lisible par un humain ;
  - audit/run_summary (Parquet, ajout)       : historique des exécutions, interrogeable dans Hive ;
  - audit/quality_checks (Parquet, ajout)    : une ligne par règle et par exécution.
"""

import uuid
from datetime import datetime

from pyspark.sql import Row

from dora_pipeline.quality import BLOCKING_RULES, DATASET_RULES, WARNING_RULES


def new_run_id():
    return datetime.now().strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:6]


def quality_check_rows(run_id, input_count, valid_count, reject_counts, warning_counts,
                       dataset_counts=None, dataset_checked=0):
    """Une ligne par règle : niveau, nombre de lignes concernées, part du total."""
    rows = []
    for rule, description in BLOCKING_RULES.items():
        count = reject_counts.get(rule, 0)
        rows.append(Row(
            run_id=run_id, rule_name=rule, rule_level="BLOCKING", description=description,
            impacted_rows=int(count), checked_rows=int(input_count),
            impacted_ratio=round(count / input_count, 6) if input_count else 0.0,
            status="PASSED" if count == 0 else "REJECTED_ROWS",
        ))
    for rule, description in WARNING_RULES.items():
        count = warning_counts.get(rule, 0)
        rows.append(Row(
            run_id=run_id, rule_name=rule, rule_level="WARNING", description=description,
            impacted_rows=int(count), checked_rows=int(valid_count),
            impacted_ratio=round(count / valid_count, 6) if valid_count else 0.0,
            status="PASSED" if count == 0 else "FLAGGED_ROWS",
        ))
    for rule, description in DATASET_RULES.items():
        count = (dataset_counts or {}).get(rule, 0)
        rows.append(Row(
            run_id=run_id, rule_name=rule, rule_level="DATASET", description=description,
            impacted_rows=int(count), checked_rows=int(dataset_checked),
            impacted_ratio=round(count / dataset_checked, 6) if dataset_checked else 0.0,
            status="PASSED" if count == 0 else "FLAGGED_ROWS",
        ))
    return rows


def run_summary_row(summary):
    """Version « à plat » du résumé, pour la table Hive audit_run_summary."""
    return Row(
        run_id=summary["run_id"],
        status=summary["status"],
        started_at=summary["started_at"],
        finished_at=summary["finished_at"],
        duration_seconds=float(summary["duration_seconds"]),
        spark_application_id=summary["spark_application_id"],
        base_path=summary["parameters"]["base_path"],
        start_date=summary["parameters"]["start_date"] or "",
        end_date=summary["parameters"]["end_date"] or "",
        processed_dates=int(summary["counts"]["processed_dates"]),
        input_rows=int(summary["counts"]["input_rows"]),
        valid_rows=int(summary["counts"]["valid_rows"]),
        rejected_rows=int(summary["counts"]["rejected_rows"]),
        reject_ratio=float(summary["counts"]["reject_ratio"]),
        rows_with_warnings=int(summary["counts"]["rows_with_warnings"]),
        incident_count=int(summary["counts"]["incidents"]),
        replayed_days=int(summary["counts"]["replayed_days"]),
        events_output_files=int(summary["output_files"]["events"]),
        report_path=summary["report_path"],
    )
