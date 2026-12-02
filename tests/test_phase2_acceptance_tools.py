"""JVM-free tests for the Phase 2 acceptance tooling and serving helpers."""
from __future__ import annotations

import importlib.util
import json
import signal
import threading
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


def _load_script(name: str, module_name: str):
    path = ROOT / "scripts" / name
    spec = importlib.util.spec_from_file_location(module_name, path)
    module = importlib.util.module_from_spec(spec)
    assert spec is not None and spec.loader is not None
    spec.loader.exec_module(module)
    return module


PHASE2_TOOLS = _load_script("phase2_tools.py", "streambharat_phase2_tools")
VERIFIER = _load_script("verify_phase2_acceptance.py", "streambharat_verify_phase2")


# ---------------------------------------------------------------------------
# phase2_tools
# ---------------------------------------------------------------------------

def _status_file(path, phase="running", healthy=21, failed=0, total=21, active=21):
    path.write_text(json.dumps({
        "phase": phase,
        "stop_requested": phase == "stopped",
        "counts": {"total": total, "healthy": healthy, "failed": failed, "active": active},
        "queries": {},
        "metrics_listener": {
            "writer": "stopped", "written_rows": 42, "flushes": 3,
            "failed_flushes": 0, "dropped_events": 0, "dropped_rows": 0,
        },
    }), encoding="utf-8")
    return path


def test_evaluate_gate_passes_only_when_all_queries_healthy():
    ok = PHASE2_TOOLS.evaluate_gate(
        {"phase": "running", "counts": {"total": 21, "healthy": 21, "failed": 0}}, 21)
    assert ok["ok"] is True
    for counts, phase in (
        ({"total": 21, "healthy": 20, "failed": 0}, "running"),
        ({"total": 21, "healthy": 21, "failed": 1}, "running"),
        ({"total": 20, "healthy": 20, "failed": 0}, "running"),
        ({"total": 21, "healthy": 21, "failed": 0}, "terminated"),
        ({"total": 21, "healthy": 21, "failed": 0}, "failed"),
    ):
        result = PHASE2_TOOLS.evaluate_gate({"phase": phase, "counts": counts}, 21)
        assert result["ok"] is False, (counts, phase)


def test_count_delta_commits_reads_only_numeric_commit_files(tmp_path):
    log_dir = tmp_path / "table" / "_delta_log"
    log_dir.mkdir(parents=True)
    (log_dir / "00000000000000000000.json").write_text("{}")
    (log_dir / "00000000000000000001.json").write_text("{}")
    (log_dir / "_chk").mkdir()
    (_chk_dir := log_dir / "_chk")  # checkpoint dir must be ignored
    assert PHASE2_TOOLS.count_delta_commits(str(tmp_path / "table")) == {
        "exists": True, "commits": 2, "max_version": 1,
    }
    assert PHASE2_TOOLS.count_delta_commits(str(tmp_path / "missing")) == {
        "exists": False, "commits": 0,
    }


def test_producer_report_evaluation_requires_zero_delivery_errors():
    good = PHASE2_TOOLS.evaluate_producer_report({
        "status": "completed", "delivery_errors": 0, "published_events": 164,
        "anomalies": {"duplicate": 14, "late": 17, "malformed": 18},
    })
    assert good["ok"] is True and good["anomalies"]["malformed"] == 18
    bad = PHASE2_TOOLS.evaluate_producer_report({
        "status": "delivery_errors", "delivery_errors": 3, "published_events": 0,
    })
    assert bad["ok"] is False and len(bad["problems"]) >= 2


def test_snapshot_counts_tables_and_checkpoints(tmp_path):
    delta_root = tmp_path / "run"
    for name, (layer, relative) in PHASE2_TOOLS.LIVE_TABLES.items():
        log_dir = delta_root / layer / relative / "_delta_log"
        log_dir.mkdir(parents=True)
        (log_dir / "00000000000000000000.json").write_text("{}")
    checkpoint_root = delta_root / "_checkpoints"
    for name in PHASE2_TOOLS.CHECKPOINT_QUERY_DIRS:
        (checkpoint_root / name).mkdir(parents=True)
    rc = PHASE2_TOOLS.main(["snapshot", "--delta-root", str(delta_root)])
    assert rc == 0


# ---------------------------------------------------------------------------
# verifier evaluators
# ---------------------------------------------------------------------------

def _write_producer_report(path, published=164, errors=0, anomalies=None):
    path.write_text(json.dumps({
        "status": "completed" if errors == 0 else "delivery_errors",
        "delivery_errors": errors,
        "published_events": published,
        "anomalies": anomalies if anomalies is not None
        else {"duplicate": 14, "late": 17, "malformed": 18},
    }), encoding="utf-8")
    return path


def _verifier_args(tmp_path, **overrides):
    delta_root = tmp_path / "run"
    status_path = _status_file(tmp_path / "status.json", phase="stopped", active=0)
    gate_path = tmp_path / "gate.json"
    gate_path.write_text(json.dumps({
        "ok": True, "phase": "running",
        "counts": {"total": 21, "healthy": 21, "failed": 0},
    }), encoding="utf-8")
    producer = _write_producer_report(tmp_path / "producer.json")
    # Materialize the Delta output directories the verifier requires.
    for name in VERIFIER.REQUIRED_TABLES + ("trending",):
        layer, relative = PHASE2_TOOLS.LIVE_TABLES[name]
        log_dir = delta_root / layer / relative / "_delta_log"
        log_dir.mkdir(parents=True)
        (log_dir / "00000000000000000000.json").write_text("{}")
    argv = [
        "--delta-root", str(delta_root),
        "--status-file", str(status_path),
        "--producer-reports", str(producer),
        "--live-gate", str(gate_path),
        "--expect-disruption",
        "--skip-postgres",
    ]
    for key, value in overrides.items():
        argv.extend([f"--{key.replace('_', '-')}", str(value)])
    return VERIFIER.build_parser().parse_args(argv)


def test_verifier_passes_with_complete_evidence(tmp_path):
    args = _verifier_args(tmp_path)
    report = VERIFIER.run_verifier(args)
    assert report["ok"] is True, report
    assert report["failure_names"] == []
    names = {c["name"]: c["status"] for c in report["checks"]}
    assert names["producer_reports"] == "pass"
    assert names["final_status"] == "pass"
    assert names["delta_outputs"] == "pass"
    assert names["metrics_health"] == "pass"
    assert names["disruption_profile"] == "pass"
    assert names["postgres_freshness"] == "skip"


def test_verifier_fails_on_stale_running_status(tmp_path):
    args = _verifier_args(tmp_path)
    stale = tmp_path / "stale-status.json"
    _status_file(stale, phase="running", active=21)
    args.status_file = str(stale)
    report = VERIFIER.run_verifier(args)
    assert report["ok"] is False
    assert "final_status" in report["failure_names"]


def test_verifier_fails_when_delivery_errors_present(tmp_path):
    args = _verifier_args(tmp_path)
    bad = _write_producer_report(tmp_path / "producer-bad.json", published=100, errors=2)
    args.producer_reports = [str(bad)]
    report = VERIFIER.run_verifier(args)
    assert report["ok"] is False
    assert "producer_reports" in report["failure_names"]


def test_verifier_fails_without_disruption_injection(tmp_path):
    args = _verifier_args(tmp_path)
    clean = _write_producer_report(
        tmp_path / "producer-clean.json",
        anomalies={"duplicate": 0, "late": 0, "malformed": 0},
    )
    args.producer_reports = [str(clean)]
    report = VERIFIER.run_verifier(args)
    assert report["ok"] is False
    assert "disruption_profile" in report["failure_names"]


def test_resume_continuity_requires_advancing_commits():
    before = {"total_commits": 10, "missing_query_checkpoints": [],
              "tables": {"bronze_player_events": {"commits": 4},
                         "stream_metrics": {"commits": 2}}}
    after_good = {"total_commits": 18, "missing_query_checkpoints": [],
                  "tables": {"bronze_player_events": {"commits": 7},
                             "stream_metrics": {"commits": 5}}}
    assert VERIFIER.evaluate_resume(before, after_good, None)["status"] == "pass"
    after_bad = {"total_commits": 10, "missing_query_checkpoints": ["kafka_q17"],
                 "tables": {"bronze_player_events": {"commits": 4},
                            "stream_metrics": {"commits": 2}}}
    result = VERIFIER.evaluate_resume(before, after_bad, None)
    assert result["status"] == "fail"


def test_postgres_check_uses_injected_connection():
    class _FakeCursor:
        def __init__(self, counts):
            self.counts = counts

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def execute(self, sql):
            self.table = sql.rsplit(".", 1)[-1]

        def fetchone(self):
            return (self.counts.get(self.table, 0),)

    def factory():
        class _FakeConnection:
            def cursor(self):
                return _FakeCursor({"stream_metrics": 12})

            def close(self):
                pass

        return _FakeConnection()

    result = VERIFIER.evaluate_postgres(connection_factory=factory)
    assert result["status"] == "pass"
    assert result["row_counts"]["stream_metrics"] == 12


def _empty_connection_factory():
    class _FakeCursor:
        def __init__(self):
            self.table = None

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def execute(self, sql):
            self.table = sql.rsplit(".", 1)[-1]

        def fetchone(self):
            return (0,)

    class _FakeConnection:
        def cursor(self):
            return _FakeCursor()

        def close(self):
            pass

    return lambda: _FakeConnection()


def test_postgres_check_fails_when_nothing_populated():
    result = VERIFIER.evaluate_postgres(connection_factory=_empty_connection_factory())
    assert result["status"] == "fail"


# ---------------------------------------------------------------------------
# serve_postgres helpers
# ---------------------------------------------------------------------------

def test_resolve_table_path_maps_lake_relative_paths_under_run_root():
    from streambharat.serve_postgres import resolve_table_path

    assert resolve_table_path("lake/gold/trending", None) == "lake/gold/trending"
    assert resolve_table_path(
        "lake/gold/stream_metrics", "lake/live_demo/run-1"
    ) == "lake/live_demo/run-1/gold/stream_metrics"
    assert resolve_table_path(
        "lake/silver/viewing_sessions_stream", "lake/live_demo/run-1"
    ) == "lake/live_demo/run-1/silver/viewing_sessions_stream"


def test_serving_signal_handlers_are_idempotent():
    from streambharat.serve_postgres import install_serving_signal_handlers

    event = threading.Event()
    original_term = signal.getsignal(signal.SIGTERM)
    original_int = signal.getsignal(signal.SIGINT)
    try:
        install_serving_signal_handlers(event)
        handler = signal.getsignal(signal.SIGTERM)
        handler(signal.SIGTERM, None)
        assert event.is_set()
        handler(signal.SIGTERM, None)  # repeated signal must not re-raise
        handler(signal.SIGINT, None)
        assert event.is_set()
    finally:
        signal.signal(signal.SIGTERM, original_term)
        signal.signal(signal.SIGINT, original_int)


# ---------------------------------------------------------------------------
# producer anomaly accounting
# ---------------------------------------------------------------------------

def test_disruption_generator_reports_and_emits_true_duplicates():
    from collections import Counter
    from datetime import datetime, timezone

    from producers.live_seven_feed import LiveEventGenerator

    fixed = datetime(2026, 12, 2, 9, 0, tzinfo=timezone.utc)
    generator = LiveEventGenerator(5, disruption_rate=1.0, clock=lambda: fixed)
    rows = generator.batch(400)
    assert sum(generator.anomalies.values()) == 400
    assert set(generator.anomalies) <= {"duplicate", "late", "malformed"}
    # Only player/subscriptions events carry event_id; duplicated business
    # events must therefore appear at least twice under that key.
    event_ids = Counter(
        event["event_id"] for _feed, _key, event in rows if "event_id" in event
    )
    assert any(count >= 2 for count in event_ids.values()), \
        "duplicate profile must publish the identical event at least twice"


def test_producer_run_report_includes_anomalies(tmp_path):
    from producers.live_seven_feed import build_parser, run

    args = build_parser().parse_args([
        "--profile", "disruption", "--disruption-rate", "0.3",
        "--dry-run", "--events-per-second", "5", "--seconds", "1",
        "--output-dir", str(tmp_path),
    ])
    result = run(args)
    assert result["status"] == "completed"
    assert result["delivery_errors"] == 0
    assert "anomalies" in result and "disruption_rate" in result
    assert result["published_events"] >= 1