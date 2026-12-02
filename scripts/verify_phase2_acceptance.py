#!/usr/bin/env python3
"""Phase 2 live acceptance verifier.

Consumes the evidence artifacts produced by scripts/run_phase2_acceptance.sh
and exits 0 only when every mandatory check passes. Warning/skipped checks are
reported truthfully and never counted as passes.

Evidence inputs
---------------
--status-file        final pipeline status JSON (phase=stopped, truthful counts)
--producer-reports   one or more seven-feed producer report JSON paths
--live-gate          gate JSON captured while the pipeline was live
--snapshot-before/--snapshot-after  Delta commit snapshots around resume
--reconciliation     optional phase2_tools reconcile JSON

PostgreSQL freshness is checked with psycopg2 when available and
--skip-postgres is not set; acceptance requires it, so an unreachable database
is a failure, not a skip.

The evaluator functions are pure (no Spark, no network unless a connector is
passed) so they are unit-testable without a JVM.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from phase2_tools import LIVE_TABLES, count_delta_commits, evaluate_producer_report, load_json

PASS, FAIL, WARN, SKIP = "pass", "fail", "warn", "skip"

REQUIRED_TABLES = (
    "bronze_player_events", "bronze_billing_subscr", "bronze_billing_settle",
    "bronze_app_search", "bronze_app_ratings", "bronze_ads_breaks",
    "bronze_ads_impressions", "dlq", "stream_metrics",
)
LIVE_PRODUCT_TABLES = (
    "trending", "q18_ledger", "sessions", "ad_delivery_stream",
    "orphan_impressions_stream", "trending_baseline", "q18_capped", "q18_alerts",
)


def _check(name: str, status: str, details: dict) -> dict:
    return {"name": name, "status": status, **details}


def evaluate_producer_reports(paths: list[str]) -> dict:
    if not paths:
        return _check("producer_reports", FAIL, {"reason": "no producer reports provided"})
    results, problems, total_published, anomalies = [], [], 0, {}
    for path in paths:
        try:
            report = load_json(path)
        except (OSError, ValueError) as exc:
            problems.append(f"{path}: unreadable ({exc})")
            results.append({"path": path, "ok": False})
            continue
        evaluated = evaluate_producer_report(report)
        evaluated["path"] = path
        results.append(evaluated)
        if not evaluated["ok"]:
            problems.append(f"{path}: {', '.join(evaluated['problems'])}")
        total_published += int(evaluated["published_events"] or 0)
        for key, value in (evaluated["anomalies"] or {}).items():
            anomalies[key] = anomalies.get(key, 0) + int(value)
    return _check(
        "producer_reports",
        PASS if not problems and total_published > 0 else FAIL,
        {"results": results, "problems": problems,
         "total_published": total_published, "anomalies": anomalies},
    )


def evaluate_live_gate(path: str | None, expected_queries: int) -> dict:
    if not path:
        return _check("live_gate", SKIP, {"reason": "no live gate evidence provided"})
    try:
        gate = load_json(path)
    except (OSError, ValueError) as exc:
        return _check("live_gate", FAIL, {"reason": f"unreadable: {exc}"})
    counts = gate.get("counts") or {}
    healthy = int(counts.get("healthy") or 0)
    failed = int(counts.get("failed") or 0)
    ok = bool(gate.get("ok")) and healthy == expected_queries and failed == 0
    return _check(
        "live_gate", PASS if ok else FAIL,
        {"ok": gate.get("ok"), "counts": counts, "phase": gate.get("phase"),
         "reason": gate.get("reason")},
    )


def evaluate_final_status(path: str, expected_queries: int) -> dict:
    try:
        status = load_json(path)
    except (OSError, ValueError) as exc:
        return _check("final_status", FAIL, {"reason": f"unreadable: {exc}"})
    problems = []
    phase = status.get("phase")
    if phase != "stopped":
        problems.append(f"final phase is {phase!r}, expected 'stopped'")
    if not status.get("stop_requested"):
        problems.append("status stop_requested is not true")
    counts = status.get("counts") or {}
    if int(counts.get("total") or 0) != expected_queries:
        problems.append(
            f"counts.total is {counts.get('total')}, expected {expected_queries}"
        )
    if int(counts.get("failed") or 0) != 0:
        problems.append(f"counts.failed is {counts.get('failed')}, expected 0")
    queries = status.get("queries") or {}
    errored = {name: state.get("error") for name, state in queries.items() if state.get("error")}
    if errored:
        problems.append(f"queries with errors: {errored}")
    if int(counts.get("active") or 0) != 0:
        problems.append("final status still reports active queries (stale state?)")
    return _check(
        "final_status", PASS if not problems else FAIL,
        {"phase": phase, "counts": counts, "problems": problems,
         "updated_at": status.get("updated_at"),
         "run_id": status.get("run_id"), "delta_root": status.get("delta_root")},
    )


def evaluate_delta_outputs(delta_root: str) -> dict:
    tables = {}
    for name in REQUIRED_TABLES + LIVE_PRODUCT_TABLES:
        layer, relative = LIVE_TABLES[name]
        tables[name] = count_delta_commits(os.path.join(delta_root, layer, relative))
    missing_required = [n for n in REQUIRED_TABLES if not tables[n]["exists"]]
    present_live = [n for n in LIVE_PRODUCT_TABLES if tables[n]["exists"]]
    problems = list(missing_required)
    # Both core live products absent means the live business layer never ran.
    if "trending" not in present_live and "q18_ledger" not in present_live:
        problems.append("no live business outputs (trending and Q18 ledger both missing)")
    status = PASS if not problems else FAIL
    return _check(
        "delta_outputs", status,
        {"tables": tables, "missing_required": missing_required,
         "present_live_products": present_live, "problems": problems},
    )


def evaluate_metrics(listener: dict | None) -> dict:
    if not isinstance(listener, dict) or "error" in listener:
        return _check("metrics_health", FAIL, {"reason": f"listener status missing: {listener}"})
    problems, warnings = [], []
    written = int(listener.get("written_rows") or 0)
    if written <= 0:
        problems.append("metrics writer persisted 0 rows")
    failed_flushes = int(listener.get("failed_flushes") or 0)
    if failed_flushes:
        problems.append(f"metrics writer had {failed_flushes} failed flush(es)")
    dropped = int(listener.get("dropped_events") or 0) + int(listener.get("dropped_rows") or 0)
    if dropped:
        warnings.append(f"{dropped} metric event/row(s) dropped under queue pressure")
    status = PASS if not problems else FAIL
    return _check(
        "metrics_health", status,
        {"written_rows": written, "flushes": listener.get("flushes"),
         "failed_flushes": failed_flushes, "dropped": dropped,
         "writer": listener.get("writer"), "last_flush_ts": listener.get("last_flush_ts"),
         "problems": problems, "warnings": warnings},
    )


def evaluate_resume(before: dict | None, after: dict | None,
                    burst_path: str | None) -> dict:
    if not before or not after:
        return _check("resume_continuity", FAIL,
                      {"reason": "--resume requires both snapshot-before and snapshot-after"})
    problems = []
    before_total = int(before.get("total_commits") or 0)
    after_total = int(after.get("total_commits") or 0)
    if after_total <= before_total:
        problems.append(
            f"no new Delta commits after resume (before={before_total}, after={after_total})"
        )
    for table in ("bronze_player_events", "stream_metrics"):
        b = int((before.get("tables", {}).get(table) or {}).get("commits") or 0)
        a = int((after.get("tables", {}).get(table) or {}).get("commits") or 0)
        if table == "bronze_player_events" and a <= b:
            problems.append(f"bronze player commits did not advance ({b} -> {a})")
        elif table != "bronze_player_events" and a < b:
            problems.append(f"{table} commits regressed ({b} -> {a})")
    missing = after.get("missing_query_checkpoints") or []
    if missing:
        problems.append(f"missing query checkpoints after resume: {missing}")
    burst = None
    if burst_path:
        try:
            burst = evaluate_producer_report(load_json(burst_path))
            if not burst["ok"]:
                problems.append(f"resume burst producer failed: {burst['problems']}")
        except (OSError, ValueError) as exc:
            problems.append(f"resume burst report unreadable: {exc}")
    return _check(
        "resume_continuity", PASS if not problems else FAIL,
        {"commits_before": before_total, "commits_after": after_total,
         "missing_checkpoints": missing, "burst": burst, "problems": problems},
    )


def evaluate_postgres(
    tables: tuple[str, ...] = (
        "stream_metrics", "live_trending", "viewing_sessions_stream",
        "ad_delivery_stream", "orphan_impressions_stream", "ad_pacing_alerts",
    ),
    connection_factory=None,
) -> dict:
    """Count serving-table rows; accept an injected connection factory for tests."""
    own_connection = None
    try:
        if connection_factory is None:
            try:
                import psycopg2
            except ImportError:
                return _check("postgres_freshness", FAIL,
                              {"reason": "psycopg2 unavailable; acceptance requires a PostgreSQL check"})
            host = os.getenv("POSTGRES_HOST", "localhost")
            port = int(os.getenv("POSTGRES_PORT", "5432"))
            config = {
                "host": host, "port": port,
                "dbname": os.getenv("POSTGRES_DB", "ottdw"),
                "user": os.getenv("POSTGRES_USER", "ott"),
                "password": os.getenv("POSTGRES_PASSWORD", "ott_local_dev"),
            }
            try:
                connection = psycopg2.connect(**config)
            except Exception as exc:
                return _check("postgres_freshness", FAIL,
                              {"reason": f"cannot reach PostgreSQL at {host}:{port}: {exc}"})
            own_connection = connection
        else:
            connection = connection_factory()
        counts = {}
        try:
            with connection.cursor() as cursor:
                for table in tables:
                    try:
                        cursor.execute(f"SELECT count(*) FROM ottdw.{table}")
                        counts[table] = int(cursor.fetchone()[0])
                    except Exception as exc:
                        try:
                            connection.rollback()
                        except Exception:
                            pass
                        counts[table] = None
                        counts[f"{table}_error"] = str(exc)
        finally:
            if own_connection is not None:
                own_connection.close()
    except Exception as exc:
        return _check("postgres_freshness", FAIL, {"reason": f"query failed: {exc}"})
    populated = {t: c for t, c in counts.items() if isinstance(c, int) and c > 0}
    live_populated = {t: c for t, c in populated.items() if t in tables}
    problems = []
    if not live_populated:
        problems.append("no live serving table in PostgreSQL has rows")
    return _check(
        "postgres_freshness", PASS if not problems else FAIL,
        {"row_counts": counts, "populated": live_populated, "problems": problems},
    )


def evaluate_reconciliation(path: str | None, require: bool,
                            expected_events: int | None) -> dict:
    if not path:
        status = FAIL if require else SKIP
        return _check("reconciliation", status,
                      {"reason": "no reconciliation evidence provided"})
    try:
        data = load_json(path)
    except (OSError, ValueError) as exc:
        return _check("reconciliation", FAIL, {"reason": f"unreadable: {exc}"})
    if data.get("skipped"):
        status = FAIL if require else WARN
        return _check("reconciliation", status,
                      {"reason": data.get("reason"), "data": data})
    problems = []
    if not data.get("ok"):
        problems.append("bronze row count does not equal published events")
    if expected_events is not None and data.get("bronze_rows") != expected_events:
        problems.append(
            f"bronze_rows={data.get('bronze_rows')} != expected {expected_events}"
        )
    return _check(
        "reconciliation", PASS if not problems else FAIL,
        {"bronze_rows": data.get("bronze_rows"),
         "expected_events": data.get("expected_events"),
         "dlq_rows": data.get("dlq_rows"), "dlq_reasons": data.get("dlq_reasons"),
         "problems": problems},
    )


def evaluate_disruption(anomalies: dict, expect: bool) -> dict:
    if not expect:
        return _check("disruption_profile", SKIP, {"reason": "not requested"})
    total = sum(int(value or 0) for value in (anomalies or {}).values())
    ok = total > 0
    return _check(
        "disruption_profile", PASS if ok else FAIL,
        {"anomalies": anomalies or {}, "total_injected": total},
    )


def run_verifier(args: argparse.Namespace, connect=None) -> dict:
    checks = []
    reports = args.producer_reports
    if isinstance(reports, str):
        reports = [p for p in reports.split(",") if p.strip()]
    producers = evaluate_producer_reports(reports)
    checks.append(producers)
    checks.append(evaluate_live_gate(args.live_gate, args.expected_queries))
    checks.append(evaluate_final_status(args.status_file, args.expected_queries))
    checks.append(evaluate_delta_outputs(args.delta_root))
    status_path = args.status_file
    try:
        listener = (load_json(status_path).get("metrics_listener"))
    except (OSError, ValueError):
        listener = None
    checks.append(evaluate_metrics(listener))
    if args.resume:
        before = load_json(args.snapshot_before) if args.snapshot_before else None
        after = load_json(args.snapshot_after) if args.snapshot_after else None
        checks.append(evaluate_resume(before, after, args.burst_report))
    else:
        checks.append(_check("resume_continuity", SKIP, {"reason": "--resume not set"}))
    if args.skip_postgres:
        checks.append(_check("postgres_freshness", SKIP,
                             {"reason": "--skip-postgres set (not valid for acceptance)"}))
    else:
        checks.append(evaluate_postgres(connect=connect))
    checks.append(evaluate_reconciliation(
        args.reconciliation, args.require_reconciliation, args.expected_events_total))
    anomalies = producers.get("anomalies") or {}
    checks.append(evaluate_disruption(anomalies, args.expect_disruption))

    failures = [c for c in checks if c["status"] == FAIL]
    report = {
        "ok": not failures,
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "delta_root": args.delta_root,
        "expected_queries": args.expected_queries,
        "checks": checks,
        "failure_names": [c["name"] for c in failures],
    }
    return report


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--delta-root", required=True)
    parser.add_argument("--status-file", required=True)
    parser.add_argument("--producer-reports", default="",
                        help="Comma-separated producer report JSON paths")
    parser.add_argument("--live-gate", default=None)
    parser.add_argument("--resume", action="store_true")
    parser.add_argument("--snapshot-before", default=None)
    parser.add_argument("--snapshot-after", default=None)
    parser.add_argument("--burst-report", default=None)
    parser.add_argument("--reconciliation", default=None)
    parser.add_argument("--require-reconciliation", action="store_true")
    parser.add_argument("--expect-disruption", action="store_true")
    parser.add_argument("--skip-postgres", action="store_true")
    parser.add_argument("--expected-queries", type=int, default=21)
    parser.add_argument("--expected-events-total", type=int, default=None)
    parser.add_argument("--output", default=None)
    return parser


def main(argv: list[str] | None = None, connect=None) -> int:
    args = build_parser().parse_args(argv)
    args.producer_reports = [p for p in args.producer_reports.split(",") if p.strip()]
    report = run_verifier(args, connect=connect)
    print(json.dumps(report, indent=2, sort_keys=True, default=str))
    if args.output:
        directory = os.path.dirname(os.path.abspath(args.output))
        os.makedirs(directory, exist_ok=True)
        with open(args.output, "w", encoding="utf-8") as handle:
            json.dump(report, handle, indent=2, sort_keys=True, default=str)
            handle.write("\n")
    failures = report.get("failure_names") or []
    if failures:
        print(f"PHASE2 VERIFICATION FAILED: {', '.join(failures)}", file=sys.stderr)
        return 1
    print("PHASE2 VERIFICATION PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())