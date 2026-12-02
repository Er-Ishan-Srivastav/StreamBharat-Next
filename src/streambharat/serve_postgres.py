"""Transactional Postgres serving for validated Delta Gold tables.

Each DataFrame is written to a staging table, followed by one transaction using
INSERT ... ON CONFLICT. A failed stage load never truncates the production table.
"""
from __future__ import annotations

import argparse
import logging
import os
import re
import signal
import threading
import uuid

import psycopg2
from pyspark.sql import DataFrame, functions as F
from delta.tables import DeltaTable

from streambharat.spark_session import create_spark

LOG = logging.getLogger("streambharat.serve_postgres")

TABLES = {
    "watch_time_daily": {
        "path": "lake/gold/watch_time_daily",
        "columns": ["viewing_date","profile_id","user_id","content_id","watched_seconds","completion_rate"],
        "keys": ["viewing_date","profile_id","content_id"],
        "date_column": "viewing_date",
    },
    "active_users_daily": {
        "path": "lake/gold/active_users_daily",
        "columns": ["activity_date","metric_type","active_users"],
        "keys": ["activity_date","metric_type"],
        "date_column": "activity_date",
    },
    "top_titles_daily": {
        "path": "lake/gold/top_titles_daily",
        "columns": ["activity_date","language","rank_no","content_id","title","viewers","watched_seconds"],
        "keys": ["activity_date","language","rank_no"],
        "date_column": "activity_date",
    },
    "live_trending": {
        "path": "lake/gold/trending",
        "columns": [
            "window_start", "window_end", "language", "content_id",
            "unique_viewers", "hour_of_day", "baseline_avg_window_viewers",
            "growth_ratio", "rank_in_language", "processed_at",
        ],
        "keys": ["window_start", "language", "rank_in_language"],
        "date_column": "window_start",
        "replace_all": True,
    },
    "campaign_daily": {
        "path": "lake/gold/campaign_daily",
        "columns": ["activity_date","campaign_id","impressions","spend_inr","daily_budget_inr","pacing_ratio","unfilled_breaks","filled_missing_impression","orphan_impressions","frequency_cap_breaches","genre_mismatch_count","alert_status"],
        "keys": ["activity_date","campaign_id"],
        "date_column": "activity_date",
    },
    "revenue_reconciliation": {
        "path": "lake/gold/revenue_reconciliation",
        "columns": ["charge_id","user_id","charge_amount","settlement_id","settlement_status","charge_ts","settlement_ts"],
        "keys": ["charge_id"],
        "date_columns": ["charge_ts", "settlement_ts"],
    },
    "royalties_quarterly": {
        "path": "lake/gold/royalties_quarterly",
        "columns": ["quarter_start","partner_id","revenue_share_inr","guarantee_topup_inr","payout_inr"],
        "keys": ["quarter_start","partner_id"],
    },
    "dq_metrics": {
        "path": "lake/gold/dq_metrics",
        "columns": ["batch_id","rule_name","severity","passed_rows","failed_rows"],
        "keys": ["batch_id","rule_name"],
    },
    "ad_pacing_alerts": {
        "path": "lake/gold/pacing_alerts_live",
        "columns": ["alert_id","alert_type","campaign_id","user_id","event_ts","spend_inr","pacing_ratio","details"],
        "keys": ["alert_id"],
        "json_columns": ["details"],
    },
    "subscriptions_scd2": {
        "path": "lake/silver/subscriptions",
        "columns": ["user_id","valid_from","plan","status","event_id","event_type","valid_to","is_current","churn_type","is_synthetic","kafka_timestamp","kafka_partition","kafka_offset"],
        "keys": ["user_id","valid_from"],
    },
    "subscription_churn": {
        "path": "lake/gold/subscription_churn",
        "columns": ["churn_type","users","refreshed_at"],
        "keys": ["churn_type"],
    },
    "viewing_sessions": {
        "path": "lake/gold/viewing_sessions",
        "columns": ["session_id","viewing_date","user_id","profile_id","device_id","content_id","report_content_id","title","language","session_start_ts","session_end_ts","session_duration_seconds","event_count","watched_seconds","max_position_sec","duration_sec","completion_rate","completed","dropoff_seconds"],
        "keys": ["session_id"],
        "date_column": "viewing_date",
    },
    "content_dropoff_daily": {
        "path": "lake/gold/content_dropoff_daily",
        "columns": ["viewing_date","report_content_id","language","sessions","viewers","watched_seconds","completed_sessions","average_completion_rate","average_dropoff_seconds"],
        "keys": ["viewing_date","report_content_id","language"],
        "date_column": "viewing_date",
    },
    "ad_delivery": {
        "path": "lake/silver/ad_delivery",
        "columns": ["delivery_id","break_id","impression_id","campaign_id","user_id","profile_id","content_id","break_filled","break_ts","ad_break_ts","duration_sec","completed","cpm_inr","delivery_status","genre_eligible","activity_date","spend_inr","break_partition","break_offset","impression_partition","impression_offset"],
        "keys": ["delivery_id"],
        "date_column": "activity_date",
    },
    "ad_fill_rate_hourly": {
        "path": "lake/gold/ad_fill_rate_hourly",
        "columns": ["hour_start","total_breaks","filled_breaks","unfilled_breaks","fill_rate"],
        "keys": ["hour_start"],
        "date_column": "hour_start",
    },
    "stream_metrics": {
        "path": "lake/gold/stream_metrics",
        "columns": ["metric_ts","query_name","topic","input_rows_per_second","processed_rows_per_second","batch_duration_ms","event_time_max","consumer_lag","freshness_seconds"],
        "keys": ["metric_ts","query_name","topic"],
        "date_column": "metric_ts",
    },
    "cdn_egress_daily": {
        "path": "lake/gold/cdn_egress_daily",
        "columns": ["activity_date","cdn","region","request_count","total_bytes","egress_gb","cost_inr","missing_rate_requests","http_4xx","http_5xx","unique_content"],
        "keys": ["activity_date","cdn","region"],
    },
    "published_metrics_reconciliation": {
        "path": "lake/gold/published_metrics_reconciliation",
        "columns": ["month","metric","actual_metric","published_value","actual_value","variance_absolute","variance_pct","tolerance_pct","reconciliation_status","investigation_hint","published_ts","compared_at"],
        "keys": ["month","metric"],
    },
    "dlq_metrics_daily": {
        "path": "lake/gold/dlq_metrics_daily",
        "columns": ["activity_date","source_topic","reason_code","invalid_records","affected_partitions","first_seen_at","last_seen_at","first_offset","last_offset"],
        "keys": ["activity_date","source_topic","reason_code"],
        "date_column": "activity_date",
    },
    "viewing_sessions_stream": {
        "path": "lake/silver/viewing_sessions_stream",
        "columns": ["session_id","user_id","profile_id","device_id","content_id","title","duration_sec","parent_series_id","language","session_start_ts","session_end_ts","event_count","heartbeat_count","max_position_sec","last_kafka_offset","session_duration_seconds","watched_seconds","completed","viewing_date","report_content_id"],
        "keys": ["session_id"],
        "date_column": "viewing_date",
    },
    "ad_delivery_stream": {
        "path": "lake/silver/ad_delivery_stream",
        "columns": ["delivery_id","break_id","impression_id","campaign_id","user_id","profile_id","content_id","break_filled","break_ts","ad_break_ts","impression_end_ts","duration_sec","completed","cpm_inr","delivery_status","activity_date","break_partition","break_offset","impression_partition","impression_offset"],
        "keys": ["delivery_id"],
        "date_column": "activity_date",
    },
    "orphan_impressions_stream": {
        "path": "lake/silver/orphan_impressions_stream",
        "columns": ["delivery_id","break_id","impression_id","campaign_id","user_id","profile_id","content_id","break_filled","break_ts","ad_break_ts","impression_end_ts","duration_sec","completed","cpm_inr","delivery_status","activity_date","break_partition","break_offset","impression_partition","impression_offset"],
        "keys": ["delivery_id"],
        "date_column": "activity_date",
    },
}


def upsert_dataframe(
    df: DataFrame,
    table_name: str,
    config: dict,
    jdbc_url: str,
    jdbc_properties: dict,
    pg_config: dict,
    date_arg: str | None = None,
) -> None:
    """Stage a Spark frame, then atomically replace one date or upsert all rows."""
    if not re.fullmatch(r"[a-z][a-z0-9_]*", table_name):
        raise ValueError("Unsafe table name")
    stage = f"stg_{table_name}_{uuid.uuid4().hex[:10]}"
    selected = df.select(*config["columns"])
    (
        selected.write.format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", f"ottdw.{stage}")
        .option("user", jdbc_properties["user"])
        .option("password", jdbc_properties["password"])
        .option("driver", "org.postgresql.Driver")
        .option("batchsize", "5000")
        .mode("error")
        .save()
    )

    columns = config["columns"]
    keys = config["keys"]
    updates = [column for column in columns if column not in keys]
    insert_columns = ", ".join(columns)
    key_columns = ", ".join(keys)
    update_sql = ", ".join(
        f"{column}=EXCLUDED.{column}" for column in updates
    )
    select_columns = ", ".join(
        f"{column}::jsonb AS {column}"
        if column in config.get("json_columns", [])
        else column
        for column in columns
    )
    conflict_action = (
        f"DO UPDATE SET {update_sql}" if update_sql else "DO NOTHING"
    )
    insert_sql = (
        f"INSERT INTO ottdw.{table_name} ({insert_columns}) "
        f"SELECT {select_columns} FROM ottdw.{stage} "
        f"ON CONFLICT ({key_columns}) {conflict_action}"
    )

    date_columns = config.get("date_columns") or (
        [config["date_column"]] if config.get("date_column") else []
    )
    if date_arg and date_columns:
        if any(not re.fullmatch(r"[a-z_]+", column) for column in date_columns):
            raise ValueError("Unsafe date column")
        date_predicates = " OR ".join(
            f"DATE({column}) = %s" for column in date_columns
        )
        delete_sql = (
            f"DELETE FROM ottdw.{table_name} WHERE ({date_predicates})"
        )
        delete_params = tuple(date_arg for _ in date_columns)
    elif config.get("replace_all"):
        # Q17 re-emits a changing top-N snapshot. Replace the serving snapshot
        # atomically so rows removed from a recomputed window do not go stale.
        delete_sql = f"DELETE FROM ottdw.{table_name}"
        delete_params = ()
    else:
        delete_sql = None
        delete_params = ()

    conn = psycopg2.connect(**pg_config)
    try:
        with conn:
            with conn.cursor() as cursor:
                if delete_sql:
                    cursor.execute(delete_sql, delete_params)
                cursor.execute(insert_sql)
                cursor.execute(f"DROP TABLE ottdw.{stage}")
    except Exception:
        # Stage creation is committed by Spark JDBC outside the transaction.
        # Clean it up without masking the original transaction exception.
        try:
            with conn:
                with conn.cursor() as cursor:
                    cursor.execute(f"DROP TABLE IF EXISTS ottdw.{stage}")
        except Exception:
            pass
        raise
    finally:
        conn.close()


def resolve_table_path(config_path: str, delta_root: str | None) -> str:
    """Map a canonical lake/... table path under a run-scoped Delta root.

    Phase 2 live acceptance keeps every output isolated under its run root
    (e.g. lake/live_demo/phase2-...). Unset delta_root preserves the historical
    shared-lake behavior exactly.
    """
    if not delta_root:
        return config_path
    relative = config_path[len("lake/"):] if config_path.startswith("lake/") else config_path
    return os.path.join(delta_root, relative)


def run_serving(
    date_arg: str | None = None,
    delta_root: str | None = None,
    stop_event: threading.Event | None = None,
    spark=None,
) -> dict:
    """Run one serving pass; returns {"served": [...], "skipped": [...]}.

    When ``spark`` is supplied (continuous mode), the caller owns the session
    lifecycle and it is NOT stopped here; otherwise a session is created and
    stopped per pass (historical behavior).
    """
    owns_spark = spark is None
    if owns_spark:
        spark = create_spark(
            "StreamBharat-Postgres-Serving",
            extra_packages=["org.postgresql:postgresql:42.7.4"],
        )
    postgres_host = os.getenv("POSTGRES_HOST", "localhost")
    postgres_port = int(os.getenv("POSTGRES_PORT", "5432"))
    postgres_db = os.getenv("POSTGRES_DB", "ottdw")
    jdbc_url = os.getenv(
        "POSTGRES_JDBC_URL",
        f"jdbc:postgresql://{postgres_host}:{postgres_port}/{postgres_db}",
    )
    jdbc_properties = {
        "user": os.getenv("POSTGRES_USER", "ott"),
        "password": os.getenv("POSTGRES_PASSWORD", "ott_local_dev"),
    }
    pg_config = {
        "host": postgres_host,
        "port": postgres_port,
        "dbname": postgres_db,
        "user": jdbc_properties["user"],
        "password": jdbc_properties["password"],
    }
    served: list[str] = []
    skipped: list[str] = []
    try:
        for table, config in TABLES.items():
            if stop_event is not None and stop_event.is_set():
                LOG.info("Serving pass interrupted by stop request before %s", table)
                break
            path = resolve_table_path(config["path"], delta_root)
            if not DeltaTable.isDeltaTable(spark, path):
                print(f"Skipping {table}; Delta path is not available: {path}")
                skipped.append(table)
                continue
            df = spark.read.format("delta").load(path)
            if date_arg:
                date_columns = config.get("date_columns") or (
                    [config["date_column"]] if config.get("date_column") else []
                )
                available_columns = [column for column in date_columns if column in df.columns]
                if available_columns:
                    date_condition = F.lit(False)
                    for date_column in available_columns:
                        date_condition = date_condition | (
                            F.to_date(F.col(date_column)) == F.to_date(F.lit(date_arg))
                        )
                    df = df.filter(date_condition)
            upsert_dataframe(
                df, table, config, jdbc_url, jdbc_properties, pg_config, date_arg
            )
            served.append(table)
    finally:
        if owns_spark:
            spark.stop()
    return {"served": served, "skipped": skipped}


def install_serving_signal_handlers(stop_event: threading.Event) -> None:
    """Idempotent termination handling for continuous serving.

    A repeated SIGTERM/SIGINT never raises KeyboardInterrupt during cleanup;
    the loop simply observes the already-set stop event and exits deterministically.
    """

    def handler(signum, _frame):
        if stop_event.is_set():
            return
        stop_event.set()
        LOG.warning("Received signal %s; serving shutdown requested", signum)

    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            signal.signal(sig, handler)
        except ValueError:  # pragma: no cover - non-main thread
            pass


def run_serving_continuous(
    delta_root: str | None = None,
    interval_seconds: float = 60.0,
    date_arg: str | None = None,
) -> dict:
    """Continuously refresh PostgreSQL serving until a stop signal arrives."""
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    stop_event = threading.Event()
    install_serving_signal_handlers(stop_event)
    spark = create_spark(
        "StreamBharat-Postgres-Serving",
        extra_packages=["org.postgresql:postgresql:42.7.4"],
    )
    passes = 0
    consecutive_failures = 0
    last_summary: dict = {}
    try:
        while not stop_event.is_set():
            try:
                last_summary = run_serving(
                    date_arg, delta_root, stop_event, spark=spark
                )
                passes += 1
                consecutive_failures = 0
                LOG.info(
                    "Serving pass %d complete: %d tables served, %d skipped",
                    passes, len(last_summary["served"]), len(last_summary["skipped"]),
                )
            except Exception as exc:
                consecutive_failures += 1
                LOG.exception(
                    "Serving pass failed (consecutive failures=%d); retrying next interval: %s",
                    consecutive_failures, exc,
                )
            if stop_event.wait(max(5.0, float(interval_seconds))):
                break
    finally:
        try:
            spark.stop()
        except Exception:
            LOG.exception("serving spark.stop() failed")
    LOG.info("Continuous serving stopped after %d pass(es)", passes)
    return {
        "passes": passes,
        "consecutive_failures": consecutive_failures,
        "last_pass": last_summary,
        "stop_requested": stop_event.is_set(),
    }


def main():
    p=argparse.ArgumentParser()
    p.add_argument("--date")
    p.add_argument("--delta-root", default=os.getenv("SERVING_DELTA_ROOT"),
                   help="Run-scoped Delta root holding lake/-relative table paths")
    p.add_argument("--continuous", action="store_true",
                   help="Refresh serving every --interval-seconds until stopped")
    p.add_argument("--interval-seconds", type=float, default=60.0)
    a=p.parse_args()
    if a.continuous:
        summary = run_serving_continuous(a.delta_root, a.interval_seconds, a.date)
        if not summary["stop_requested"]:
            raise SystemExit(1)
    else:
        run_serving(a.date, a.delta_root)

if __name__=="__main__":
    main()
