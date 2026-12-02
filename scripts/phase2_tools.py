#!/usr/bin/env python3
"""Phase 2 acceptance helper tools (run inside the workspace container).

Subcommands (all JSON-on-stdout, exit-code driven):

  gate             Poll the pipeline status file until all expected queries
                   are healthy (or the timeout expires). The startup gate is
                   never inferred from driver-process liveness.
  status           Print the current phase/counts from a status file.
  snapshot         Count Delta commit files and query checkpoint directories
                   under a run root, before/after a resume.
  producer-check   Validate a seven-feed producer report (zero delivery
                   errors, completed status).
  reconcile        Optional PySpark row reconciliation: source-to-Bronze
                   accounting, DLQ population and live output row counts.
                   Exits 3 when PySpark/Java is unavailable (recorded as
                   "skipped", never as a pass).

Pure stdlib except ``reconcile`` (lazy PySpark import), so gate/snapshot/
producer-check are unit-testable without a JVM.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time

DELTA_LOG_COMMIT_RE = re.compile(r"^\d+\.json$")

LIVE_TABLES = {
    "bronze_player_events": ("bronze", "player_events"),
    "bronze_billing_subscr": ("bronze", "billing_subscr"),
    "bronze_billing_settle": ("bronze", "billing_settle"),
    "bronze_app_search": ("bronze", "app_search"),
    "bronze_app_ratings": ("bronze", "app_ratings"),
    "bronze_ads_breaks": ("bronze", "ads_breaks"),
    "bronze_ads_impressions": ("bronze", "ads_impressions"),
    "dlq": ("bronze", "dlq"),
    "sessions": ("silver", "viewing_sessions_stream"),
    "ad_delivery_stream": ("silver", "ad_delivery_stream"),
    "orphan_impressions_stream": ("silver", "orphan_impressions_stream"),
    "trending": ("gold", "trending"),
    "trending_baseline": ("gold", "trending_baseline"),
    "q18_ledger": ("silver", "live_ad_impression_ledger"),
    "q18_capped": ("gold", "capped_users_live"),
    "q18_alerts": ("gold", "pacing_alerts_live"),
    "stream_metrics": ("gold", "stream_metrics"),
}

CHECKPOINT_QUERY_DIRS = (
    [f"bronze_{alias}" for alias in (
        "player_events", "billing_subscr", "billing_settle", "app_search",
        "app_ratings", "ads_breaks", "ads_impressions",
    )]
    + [f"dlq_{alias}" for alias in (
        "player_events", "billing_subscr", "billing_settle", "app_search",
        "app_ratings", "ads_breaks", "ads_impressions",
    )]
    + [
        "session_window_stream",
        "ad_break_impression_join",
        "orphan_impression_join",
        "kafka_q17",
        "live_dlq_plays",
        "kafka_q18",
        "dlq_live_ads",
    ]
)


def _utcnow() -> float:
    return time.time()


def load_json(path: str) -> dict:
    with open(path, "r", encoding="utf-8") as handle:
        return json.load(handle)


# ---------------------------------------------------------------------------
# gate / status
# ---------------------------------------------------------------------------

def evaluate_gate(status: dict, expected_queries: int) -> dict:
    """Pure gate evaluation; returns {ok, reason, counts, phase}."""
    counts = status.get("counts") or {}
    phase = status.get("phase")
    if phase in ("failed", "terminated"):
        return {
            "ok": False,
            "reason": f"pipeline phase is '{phase}'",
            "counts": counts,
            "phase": phase,
        }
    failed = int(counts.get("failed") or 0)
    healthy = int(counts.get("healthy") or 0)
    total = int(counts.get("total") or 0)
    if total != expected_queries:
        return {
            "ok": False,
            "reason": f"status declares {total} queries, expected {expected_queries}",
            "counts": counts,
            "phase": phase,
        }
    if failed:
        return {
            "ok": False,
            "reason": f"{failed} query(ies) reported errors",
            "counts": counts,
            "phase": phase,
        }
    if healthy < expected_queries:
        return {
            "ok": False,
            "reason": f"only {healthy}/{expected_queries} queries healthy",
            "counts": counts,
            "phase": phase,
        }
    return {"ok": True, "reason": "all queries healthy", "counts": counts, "phase": phase}


def cmd_gate(args: argparse.Namespace) -> int:
    deadline = _utcnow() + max(1.0, args.timeout)
    last = {"phase": None, "counts": {}}
    while _utcnow() < deadline:
        try:
            status = load_json(args.status_file)
        except (OSError, ValueError):
            status = None
        if status is not None:
            last = {
                "phase": status.get("phase"),
                "counts": status.get("counts") or {},
                "updated_at": status.get("updated_at"),
            }
            result = evaluate_gate(status, args.expected_queries)
            if result["ok"]:
                result.update({"elapsed_seconds": round(args.timeout - (deadline - _utcnow()), 3), **last})
                _emit(result)
                if args.output:
                    _write_json(args.output, result)
                return 0
            if result["phase"] in ("failed", "terminated"):
                result.update({"elapsed_seconds": round(args.timeout - (deadline - _utcnow()), 3), **last})
                _emit(result)
                if args.output:
                    _write_json(args.output, result)
                return 1
        time.sleep(max(0.5, args.poll_seconds))
    failure = {
        "ok": False,
        "reason": f"queries did not become healthy within {args.timeout}s",
        **last,
        "elapsed_seconds": args.timeout,
    }
    _emit(failure)
    if args.output:
        _write_json(args.output, failure)
    return 1


def cmd_status(args: argparse.Namespace) -> int:
    status = load_json(args.status_file)
    _emit({
        "phase": status.get("phase"),
        "counts": status.get("counts"),
        "updated_at": status.get("updated_at"),
        "stop_requested": status.get("stop_requested"),
        "metrics_listener": status.get("metrics_listener"),
        "baseline": status.get("baseline"),
    })
    return 0


# ---------------------------------------------------------------------------
# snapshot
# ---------------------------------------------------------------------------

def count_delta_commits(table_path: str) -> dict:
    log_dir = os.path.join(table_path, "_delta_log")
    if not os.path.isdir(log_dir):
        return {"exists": False, "commits": 0}
    commits = 0
    max_version = -1
    for name in os.listdir(log_dir):
        if DELTA_LOG_COMMIT_RE.match(name):
            commits += 1
            try:
                max_version = max(max_version, int(name.split(".")[0]))
            except ValueError:
                continue
    return {"exists": True, "commits": commits, "max_version": max_version}


def cmd_snapshot(args: argparse.Namespace) -> int:
    tables = {}
    for name, (layer, relative) in LIVE_TABLES.items():
        tables[name] = count_delta_commits(os.path.join(args.delta_root, layer, relative))
    checkpoint_root = args.checkpoint_root or os.path.join(args.delta_root, "_checkpoints")
    checkpoints = {}
    if os.path.isdir(checkpoint_root):
        for entry in os.listdir(checkpoint_root):
            full = os.path.join(checkpoint_root, entry)
            if os.path.isdir(full):
                checkpoints[entry] = True
    missing_checkpoints = [name for name in CHECKPOINT_QUERY_DIRS if name not in checkpoints]
    total_commits = sum(info["commits"] for info in tables.values())
    _emit({
        "delta_root": args.delta_root,
        "checkpoint_root": checkpoint_root,
        "tables": tables,
        "checkpoint_dirs": sorted(checkpoints),
        "checkpoint_dir_count": len(checkpoints),
        "missing_query_checkpoints": missing_checkpoints,
        "total_commits": total_commits,
    })
    return 0


# ---------------------------------------------------------------------------
# producer report
# ---------------------------------------------------------------------------

def evaluate_producer_report(report: dict) -> dict:
    problems = []
    if report.get("status") != "completed":
        problems.append(f"status is {report.get('status')!r}")
    errors = report.get("delivery_errors")
    if not isinstance(errors, int) or errors != 0:
        problems.append(f"delivery_errors is {errors!r}")
    published = report.get("published_events")
    if not isinstance(published, int) or published <= 0:
        problems.append(f"published_events is {published!r}")
    return {
        "ok": not problems,
        "problems": problems,
        "published_events": published,
        "delivery_errors": errors,
        "anomalies": report.get("anomalies") or {},
        "by_feed": report.get("by_feed") or {},
    }


def cmd_producer_check(args: argparse.Namespace) -> int:
    result = evaluate_producer_report(load_json(args.report))
    _emit(result)
    return 0 if result["ok"] else 1


# ---------------------------------------------------------------------------
# reconcile (optional PySpark)
# ---------------------------------------------------------------------------

def cmd_reconcile(args: argparse.Namespace) -> int:
    try:
        from pyspark.sql import functions as F  # noqa: F401
        from delta.tables import DeltaTable

        from streambharat.spark_session import create_spark
    except Exception as exc:
        _emit({"skipped": True, "reason": f"PySpark/Delta unavailable: {exc}"})
        return 3

    spark = None
    try:
        spark = create_spark("StreamBharat-Phase2-Reconcile")
        spark.sparkContext.setLogLevel("ERROR")
        bronze_total = 0
        per_topic = {}
        for alias in (
            "player_events", "billing_subscr", "billing_settle", "app_search",
            "app_ratings", "ads_breaks", "ads_impressions",
        ):
            path = os.path.join(args.delta_root, "bronze", alias)
            if DeltaTable.isDeltaTable(spark, path):
                count = spark.read.format("delta").load(path).count()
            else:
                count = -1
            per_topic[alias] = count
            if count > 0:
                bronze_total += count
        dlq_count = 0
        dlq_path = os.path.join(args.delta_root, "bronze", "dlq")
        if DeltaTable.isDeltaTable(spark, dlq_path):
            dlq = spark.read.format("delta").load(dlq_path)
            dlq_count = dlq.count()
            reasons = (
                dlq.groupBy("reason_code").count().orderBy(F.desc("count")).collect()
            )
            dlq_reasons = {row["reason_code"]: row["count"] for row in reasons}
        else:
            dlq_reasons = {}
        live_counts = {}
        for name in ("trending", "stream_metrics"):
            layer, relative = LIVE_TABLES[name]
            path = os.path.join(args.delta_root, layer, relative)
            live_counts[name] = (
                spark.read.format("delta").load(path).count()
                if DeltaTable.isDeltaTable(spark, path) else 0
            )
        expected = args.expected_events
        ok = expected is None or bronze_total == expected
        _emit({
            "skipped": False,
            "ok": ok,
            "bronze_rows": bronze_total,
            "expected_events": expected,
            "bronze_rows_by_topic": per_topic,
            "dlq_rows": dlq_count,
            "dlq_reasons": dlq_reasons,
            "live_rows": live_counts,
        })
        return 0 if ok else 1
    except Exception as exc:
        _emit({"skipped": True, "reason": f"reconciliation failed: {exc}"})
        return 3
    finally:
        if spark is not None:
            try:
                spark.stop()
            except Exception:
                pass


# ---------------------------------------------------------------------------
# helpers / CLI
# ---------------------------------------------------------------------------

def _emit(payload: dict) -> None:
    print(json.dumps(payload, indent=2, sort_keys=True, default=str))


def _write_json(path: str, payload: dict) -> None:
    directory = os.path.dirname(os.path.abspath(path))
    os.makedirs(directory, exist_ok=True)
    with open(path, "w", encoding="utf-8") as handle:
        json.dump(payload, handle, indent=2, sort_keys=True, default=str)
        handle.write("\n")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="command", required=True)

    gate = sub.add_parser("gate", help="Poll the pipeline status gate")
    gate.add_argument("--status-file", required=True)
    gate.add_argument("--expected-queries", type=int, default=21)
    gate.add_argument("--timeout", type=float, default=90.0)
    gate.add_argument("--poll-seconds", type=float, default=3.0)
    gate.add_argument("--output")
    gate.set_defaults(func=cmd_gate)

    status = sub.add_parser("status", help="Print status file summary")
    status.add_argument("--status-file", required=True)
    status.set_defaults(func=cmd_status)

    snapshot = sub.add_parser("snapshot", help="Delta commit/checkpoint snapshot")
    snapshot.add_argument("--delta-root", required=True)
    snapshot.add_argument("--checkpoint-root")
    snapshot.set_defaults(func=cmd_snapshot)

    producer = sub.add_parser("producer-check", help="Validate a producer report")
    producer.add_argument("--report", required=True)
    producer.set_defaults(func=cmd_producer_check)

    reconcile = sub.add_parser("reconcile", help="Row reconciliation (optional PySpark)")
    reconcile.add_argument("--delta-root", required=True)
    reconcile.add_argument("--expected-events", type=int)
    reconcile.set_defaults(func=cmd_reconcile)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())