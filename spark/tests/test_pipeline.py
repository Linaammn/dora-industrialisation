"""Test de bout en bout du pipeline sur le jeu « sale » (tests/fixtures).

Lancement (sans cluster, Spark en local) :
    cd spark && pip install pyspark==3.5.8 pytest && PYTHONPATH=src pytest -q tests
"""

import json
import shutil
import sys
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "src"))
sys.path.insert(0, str(HERE.parent / "jobs"))

import dora_pipeline_job  # noqa: E402

EXPECTED_REJECTS = {
    "evt-0001": "DUPLICATE_EVENT_ID",
    "evt-0003": "MISSING_MANDATORY_FIELD",
    "evt-0004": "INVALID_TIMESTAMP",
    "evt-0005": "INVALID_TYPE",
    "evt-0006": "OUT_OF_RANGE",
    "evt-0007": "INVALID_ENVIRONMENT",
    "evt-0008": "DATE_PARTITION_MISMATCH",
    "evt-0009": "UNKNOWN_APP_ID",
}


@pytest.fixture(scope="module")
def run_output(tmp_path_factory):
    base = tmp_path_factory.mktemp("lake") / "datalake"
    shutil.copytree(HERE / "fixtures" / "mini_datalake", base)
    raw_files_before = sorted(p.name for p in (base / "raw").rglob("*"))

    SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false").getOrCreate()
    dora_pipeline_job.main(["--base-path", f"file://{base}", "--run-id", "test-run", "--shuffle-partitions", "2"])

    spark = SparkSession.builder.master("local[2]").getOrCreate()
    yield spark, base, raw_files_before
    spark.stop()


def test_raw_zone_untouched(run_output):
    _, base, raw_files_before = run_output
    assert sorted(p.name for p in (base / "raw").rglob("*")) == raw_files_before


def test_each_blocking_rule_rejects_its_row(run_output):
    spark, base, _ = run_output
    rejects = spark.read.parquet(f"file://{base}/audit/rejects").collect()
    by_id = {r["event_id"]: r["rejection_reason"] for r in rejects if r["event_id"] != "evt-0012"}
    for event_id, reason in EXPECTED_REJECTS.items():
        assert by_id.get(event_id) == reason, event_id
    assert any(r["rejection_reason"] == "MALFORMED_LINE" for r in rejects)
    assert len(rejects) == len(EXPECTED_REJECTS) + 1


def test_valid_rows_are_enriched_and_typed(run_output):
    spark, base, _ = run_output
    events = spark.read.parquet(f"file://{base}/processed/events")
    rows = {r["event_id"]: r for r in events.collect()}
    assert set(rows) == {"evt-0001", "evt-0010", "evt-0011"}
    first = rows["evt-0001"]
    assert first["app_name"] == "Payment API" and first["team_name"] == "Payments"
    assert first["sla_ms"] == 250 and first["status_code"] == 200
    assert dict(events.dtypes)["response_time_ms"] == "int"


def test_warnings_do_not_reject(run_output):
    spark, base, _ = run_output
    row = spark.read.parquet(f"file://{base}/processed/events").filter("event_id = 'evt-0010'").first()
    flags = set(row["quality_flags"].split(","))
    assert {"SEVERITY_INCONSISTENT", "SLA_FLAG_INCONSISTENT", "UNKNOWN_DEPLOYMENT",
            "ERROR_WITHOUT_ERROR_CODE"} <= flags


def test_run_summary_written(run_output):
    _, base, _ = run_output
    report = json.loads((base / "audit/runs/run_id=test-run/run_summary.json").read_text())
    assert report["status"] == "SUCCESS"
    assert report["counts"]["input_rows"] == 12
    assert report["counts"]["valid_rows"] == 3
    assert report["counts"]["rejected_rows"] == 9
