"""Unified 21-query live streaming pipeline over the seven canonical feeds.

One SparkSession, one metrics listener and one deterministic lifecycle drive
the whole Phase 2 live acceptance surface:

  family            count  query names
  ----------------  -----  -------------------------------------------------
  Bronze consumers      7  streambharat_bronze_<alias>
  DLQ validators        7  streambharat_dlq_<alias>
  Q9 sessions           1  streambharat_session_windows
  Q10 ad matching       1  streambharat_ad_break_impression_join
  Orphan impressions    1  streambharat_orphan_impressions
  Q17 trending          1  streambharat_kafka_q17_trending
  Live player DLQ       1  streambharat_live_dlq_plays
  Q18 ad pacing         1  streambharat_kafka_q18_ad_pacing
  Live ad DLQ           1  streambharat_live_dlq_ads
                         21 total

Design decisions recorded for Phase 2 stabilization (do not revert without a
tested reason):

* Queries start in staggered family groups (Bronze -> DLQ -> stateful Q9/Q10
  -> live products) with a configurable inter-query delay. This bounds the
  first-batch/Delta-creation contention that previously pushed trigger
  executions past the 10-second trigger on the 2-core acceptance worker.
* Every query gets an explicit ``processingTime`` trigger. The historical Q9
  and Q10 standalone jobs started with no trigger (back-to-back micro-batches);
  on a 2-core worker that starves every other query. Watermarks, session
  windows, lateness bounds, checkpoint semantics and output contracts are
  unchanged.
* Metrics never run on the listener callback thread (see monitoring.py); the
  writer thread coalesces rows and Delta-commits off the business path.
* The Q17 historical baseline is built by a bounded background thread once the
  Bronze player table exists. Until then, or when the baseline table is
  absent, Q17 persists live plays and recomputes trends against an
  explicitly-empty baseline frame (growth ratios are then not comparable to
  a historical baseline; this degraded state is logged, never silent).
* Q18 consumes the canonical ``ott.ads.impressions`` feed: its payload is a
  superset of the committed AD_SCHEMA contract, so the pacing logic is
  unchanged while the pipeline stays on the seven canonical feeds. The legacy
  ``ott.live.ads``/``ott.live.plays`` topics remain the workbook-demo
  interface and are not consumed here. Q17 derives its play rows from
  ``ott.player.events`` (event_ts = client_ts falling back to server_ts;
  language enriched from the catalogue) and applies the same validation
  reason-code rules as the committed live DLQ contract.
* A truthful status file (atomic JSON writes) records per-query
  registered/started/healthy/active/error state, listener writer state,
  baseline state and the shutdown phase. The acceptance startup gate reads
  this file; it is never inferred from driver-process liveness.
* Shutdown is deterministic and idempotent: repeated SIGTERM/SIGINT never
  re-enter cleanup; queries are stopped exactly once, actual termination is
  awaited under a bounded budget, metrics are drained/detached while Spark
  is still available, and ``spark.stop()`` runs exactly once.
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import sys
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType, IntegerType, MapType, StringType, StructField, StructType,
)

from streambharat.ad_matching_stream import (
    _merge_delivery,
    build_matched_delivery,
    build_orphan_impressions,
    read_break_stream,
    read_impression_stream,
)
from streambharat.bronze_ingest import SOURCE_TOPICS, start_topic_query
from streambharat.dlq_ingest import start_topic_validation
from streambharat.kafka_streams import _merge_live_dlq, kafka_json_stream
from streambharat.monitoring import (
    attach_streaming_metrics,
    detach_streaming_metrics,
)
from streambharat.q17_trending import (
    _persist_and_recompute_trends,
    build_historical_baseline,
)
from streambharat.q18_live_ad_pacing import AD_SCHEMA, _process_ads_batch
from streambharat.q1_catalog import read_catalog_snapshot
from streambharat.session_stream import build_session_stream, merge_sessions
from streambharat.spark_session import create_spark

LOG = logging.getLogger("streambharat.live_pipeline")

EXPECTED_QUERY_COUNT = 21
DLQ_TOPIC = "ott.dlq"


def _utcnow_iso() -> str:
    return datetime.now(timezone.utc).replace(tzinfo=None).isoformat(sep=" ", timespec="seconds")


@dataclass(frozen=True)
class QuerySpec:
    key: str
    name: str
    family: str
    group: int


def build_query_plan() -> list[QuerySpec]:
    """The canonical 21-query plan, in start order (grouped by family)."""
    specs: list[QuerySpec] = []
    aliases = list(SOURCE_TOPICS)
    for alias in aliases:
        specs.append(QuerySpec(
            key=f"bronze:{alias}",
            name=f"streambharat_bronze_{alias}",
            family="bronze",
            group=1,
        ))
    for alias in aliases:
        specs.append(QuerySpec(
            key=f"dlq:{alias}",
            name=f"streambharat_dlq_{alias}",
            family="dlq",
            group=2,
        ))
    specs.append(QuerySpec("session", "streambharat_session_windows", "sessions", 3))
    specs.append(QuerySpec(
        "ad_matched", "streambharat_ad_break_impression_join", "ad_matching", 3
    ))
    specs.append(QuerySpec("ad_orphan", "streambharat_orphan_impressions", "ad_matching", 3))
    specs.append(QuerySpec("q17_trending", "streambharat_kafka_q17_trending", "q17", 4))
    specs.append(QuerySpec("q17_plays_dlq", "streambharat_live_dlq_plays", "q17", 4))
    specs.append(QuerySpec("q18_ad_pacing", "streambharat_kafka_q18_ad_pacing", "q18", 4))
    specs.append(QuerySpec("q18_ads_dlq", "streambharat_live_dlq_ads", "q18", 4))
    if len(specs) != EXPECTED_QUERY_COUNT:
        raise AssertionError(f"query plan must contain {EXPECTED_QUERY_COUNT} queries")
    names = [spec.name for spec in specs]
    if len(set(names)) != len(names):
        raise AssertionError("query plan names must be unique")
    return specs


@dataclass
class PipelineConfig:
    delta_root: str
    bootstrap_servers: str = "localhost:9092"
    status_file: str | None = None
    checkpoint_root: str | None = None
    catalog_path: str | None = None
    campaigns_path: str = "data/raw/ads/ad_campaigns.csv"
    as_of: str | None = None
    run_id: str | None = None
    bronze_offsets: str = "earliest"
    stateful_offsets: str = "latest"
    trigger_seconds: int = 10
    start_stagger_seconds: float = 1.0
    drain_seconds: float = 30.0
    stop_wait_seconds: float = 60.0
    heartbeat_seconds: float = 5.0
    max_offsets_per_trigger: int = 50000
    ad_watermark: str = "45 minutes"
    lateness_minutes: int = 15
    session_watermark: str = "12 minutes"
    session_gap: str = "30 minutes"
    trending_window_minutes: int = 5
    trending_slide_seconds: int = 30
    trending_late_minutes: int = 12
    min_viewers: int = 1
    top_n: int = 10
    trending_topic: str = "ott.metrics.trending"
    alerts_topic: str = "ott.alerts.ad_pacing"
    match_start: str | None = None
    match_hours: float = 3.0
    plays_topic: str = "ott.player.events"
    ads_impressions_topic: str = "ott.ads.impressions"
    breaks_topic: str = "ott.ads.breaks"
    player_topic: str = "ott.player.events"
    wait_baseline_seconds: float = 900.0
    build_baseline: bool = True

    # Derived at __post_init__ ------------------------------------------------
    resolved_catalog: str | None = field(default=None, init=False)

    def __post_init__(self) -> None:
        if not self.delta_root:
            raise ValueError("delta_root is required")
        self.checkpoint_root = self.checkpoint_root or os.path.join(
            self.delta_root, "_checkpoints"
        )
        self.as_of = self.as_of or datetime.now(timezone.utc).date().isoformat()
        self.status_file = self.status_file or os.path.join(
            self.delta_root, "pipeline_status.json"
        )
        self.bronze_base = os.path.join(self.delta_root, "bronze")
        self.dlq_path = os.path.join(self.bronze_base, "dlq")
        self.live_plays_dlq_path = os.path.join(self.dlq_path, "live_plays_events")
        self.live_ads_dlq_path = os.path.join(self.dlq_path, "live_ads_events")
        self.silver_base = os.path.join(self.delta_root, "silver")
        self.gold_base = os.path.join(self.delta_root, "gold")
        self.sessions_output = os.path.join(self.silver_base, "viewing_sessions_stream")
        self.matched_output = os.path.join(self.silver_base, "ad_delivery_stream")
        self.orphan_output = os.path.join(self.silver_base, "orphan_impressions_stream")
        self.trending_output = os.path.join(self.gold_base, "trending")
        self.trending_baseline = os.path.join(self.gold_base, "trending_baseline")
        self.trending_live_events = os.path.join(
            self.trending_output, "_kafka_live_play_events"
        )
        self.q18_ledger = os.path.join(self.silver_base, "live_ad_impression_ledger")
        self.q18_cap_state = os.path.join(self.silver_base, "live_ad_caps_state")
        self.q18_spend_state = os.path.join(self.silver_base, "live_ad_spend_state")
        self.q18_capped = os.path.join(self.gold_base, "capped_users_live")
        self.q18_alerts = os.path.join(self.gold_base, "pacing_alerts_live")
        self.metrics_output = os.path.join(self.gold_base, "stream_metrics")
        self.reference_dir = os.path.join(self.delta_root, "reference")
        if self.trigger_seconds < 1:
            raise ValueError("trigger_seconds must be positive")

    @property
    def bronze_player_path(self) -> str:
        return os.path.join(self.bronze_base, "player_events")

    def paths_manifest(self) -> dict[str, str]:
        """All run-scoped Delta/checkpoint paths, for the status file and verifier."""
        return {
            "bronze_base": self.bronze_base,
            "bronze_player": self.bronze_player_path,
            "dlq": self.dlq_path,
            "live_plays_dlq": self.live_plays_dlq_path,
            "live_ads_dlq": self.live_ads_dlq_path,
            "checkpoint_root": self.checkpoint_root,
            "sessions": self.sessions_output,
            "ad_delivery_stream": self.matched_output,
            "orphan_impressions_stream": self.orphan_output,
            "trending": self.trending_output,
            "trending_baseline": self.trending_baseline,
            "trending_live_events": self.trending_live_events,
            "q18_ledger": self.q18_ledger,
            "q18_cap_state": self.q18_cap_state,
            "q18_spend_state": self.q18_spend_state,
            "q18_capped": self.q18_capped,
            "q18_alerts": self.q18_alerts,
            "stream_metrics": self.metrics_output,
            "status_file": self.status_file,
        }


@dataclass
class PipelineContext:
    spark: Any
    cfg: PipelineConfig
    registry: "QueryRegistry"
    status: "PipelineStatusWriter"
    shared: dict[str, Any] = field(default_factory=dict)
    listener: Any = None
    shutdown_done: bool = False


class QueryRegistry:
    """Thread-safe truthful per-query state for the status file."""

    def __init__(self, specs: list[QuerySpec]):
        self._lock = threading.Lock()
        self._order = [spec.name for spec in specs]
        self._state: dict[str, dict[str, Any]] = {
            spec.name: {
                "family": spec.family,
                "group": spec.group,
                "registered_at": _utcnow_iso(),
                "started_at": None,
                "first_progress_at": None,
                "last_progress_at": None,
                "last_batch_id": None,
                "active": False,
                "healthy": False,
                "idle_polls": 0,
                "error": None,
            }
            for spec in specs
        }

    def mark_started(self, name: str) -> None:
        with self._lock:
            state = self._state.get(name)
            if state is not None and state["started_at"] is None:
                state["started_at"] = _utcnow_iso()

    def mark_progress(self, name: str) -> None:
        with self._lock:
            state = self._state.get(name)
            if state is None:
                return
            now = _utcnow_iso()
            if state["first_progress_at"] is None:
                state["first_progress_at"] = now
            state["last_progress_at"] = now

    def mark_failed(self, name: str, error: str) -> None:
        with self._lock:
            state = self._state.get(name)
            if state is not None and state["error"] is None:
                state["error"] = str(error)

    def refresh(self, queries: dict[str, Any], stop_requested: bool) -> None:
        """Reconcile active/healthy state against the real query objects."""
        with self._lock:
            for name, query in queries.items():
                state = self._state.get(name)
                if state is None:
                    continue
                active = _safe_is_active(query)
                state["active"] = active
                if active:
                    state["idle_polls"] += 1
                    try:
                        last = query.lastProgress
                        if last is not None:
                            state["last_batch_id"] = int(
                                getattr(last, "batchId", state["last_batch_id"] or 0)
                            )
                    except Exception:
                        pass
                    observed = (
                        state["first_progress_at"] is not None
                        or state["idle_polls"] >= 2
                    )
                    state["healthy"] = bool(
                        state["started_at"] is not None and observed and not state["error"]
                    )
                else:
                    state["healthy"] = False
                    if (
                        state["started_at"] is not None
                        and not stop_requested
                        and state["error"] is None
                    ):
                        state["error"] = "query no longer active"

    def mark_stopped(self) -> None:
        """Reflect the real post-stop state: nothing active, nothing healthy.

        Called once during deterministic shutdown after queries have actually
        terminated, so the final status file is truthful instead of a stale
        running snapshot. Errors recorded earlier are preserved.
        """
        with self._lock:
            for state in self._state.values():
                state["active"] = False
                state["healthy"] = False

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {name: dict(state) for name, state in self._state.items()}

    def counts(self) -> dict[str, int]:
        snapshot = self.snapshot()
        return {
            "total": len(snapshot),
            "registered": sum(1 for s in snapshot.values()),
            "started": sum(1 for s in snapshot.values() if s["started_at"]),
            "healthy": sum(1 for s in snapshot.values() if s["healthy"]),
            "active": sum(1 for s in snapshot.values() if s["active"]),
            "failed": sum(1 for s in snapshot.values() if s["error"]),
        }


def _safe_is_active(query: Any) -> bool:
    if query is None:
        return False
    try:
        return bool(query.isActive)
    except Exception:
        return False


class PipelineStatusWriter:
    """Atomic, truthful JSON status file for the acceptance startup gate."""

    def __init__(self, path: str, base: dict[str, Any]):
        self.path = path
        self._lock = threading.Lock()
        self._phase = "starting"
        self._base = dict(base)
        self._extra: dict[str, Any] = {}

    def set_phase(self, phase: str) -> None:
        with self._lock:
            self._phase = phase

    def set_extra(self, key: str, value: Any) -> None:
        with self._lock:
            self._extra[key] = value

    def build(
        self,
        registry: QueryRegistry | None = None,
        listener: Any = None,
        stop_requested: bool = False,
        spark: Any = None,
    ) -> dict[str, Any]:
        with self._lock:
            payload: dict[str, Any] = dict(self._base)
            payload.update(self._extra)
            payload["phase"] = self._phase
            payload["updated_at"] = _utcnow_iso()
            payload["stop_requested"] = bool(stop_requested)
            if registry is not None:
                payload["queries"] = registry.snapshot()
                payload["counts"] = registry.counts()
            if listener is not None and hasattr(listener, "status"):
                try:
                    payload["metrics_listener"] = listener.status()
                except Exception as exc:
                    payload["metrics_listener"] = {"error": str(exc)}
            if spark is not None:
                try:
                    payload["spark_app_id"] = spark.sparkContext.applicationId
                except Exception:
                    pass
            return payload

    def publish(
        self,
        registry: QueryRegistry | None = None,
        listener: Any = None,
        stop_requested: bool = False,
        spark: Any = None,
    ) -> None:
        payload = self.build(registry, listener, stop_requested, spark)
        try:
            directory = os.path.dirname(os.path.abspath(self.path))
            os.makedirs(directory, exist_ok=True)
            temporary = self.path + ".tmp"
            with open(temporary, "w", encoding="utf-8") as handle:
                json.dump(payload, handle, indent=2, sort_keys=True)
                handle.write("\n")
            os.replace(temporary, self.path)
        except Exception:
            LOG.exception("Could not write pipeline status file %s", self.path)


class StatusReporter(threading.Thread):
    """Periodically reconciles and publishes truthful status."""

    def __init__(self, ctx: PipelineContext, queries: dict[str, Any],
                 stop_event: threading.Event, interval_seconds: float):
        super().__init__(name="streambharat-status-reporter", daemon=True)
        self._ctx = ctx
        self._queries = queries
        self._stop = stop_event
        self._interval = max(1.0, float(interval_seconds))

    def run(self) -> None:
        while not self._stop.is_set():
            try:
                self._ctx.registry.refresh(self._queries, self._stop.is_set())
                self._ctx.status.publish(
                    registry=self._ctx.registry,
                    listener=self._ctx.listener,
                    stop_requested=self._stop.is_set(),
                    spark=self._ctx.spark,
                )
            except Exception:
                LOG.exception("Status reporter iteration failed")
            self._stop.wait(self._interval)


class BaselineBuilder(threading.Thread):
    """Bounded background build of the Q17 historical baseline.

    Waits for the Bronze player table to exist, then builds the baseline once.
    An already-existing baseline table is never overwritten (resume
    continuity). Failure degrades Q17 to the empty-baseline frame instead of
    blocking or failing the query.
    """

    def __init__(self, ctx: PipelineContext, stop_event: threading.Event,
                 poll_seconds: float = 5.0, max_attempts: int = 3):
        super().__init__(name="streambharat-q17-baseline-builder", daemon=True)
        self._ctx = ctx
        self._stop = stop_event
        self._poll = max(1.0, float(poll_seconds))
        self._max_attempts = max(1, int(max_attempts))

    def _record(self, **state: Any) -> None:
        self._ctx.status.set_extra("baseline", state)

    def run(self) -> None:
        cfg = self._ctx.cfg
        spark = self._ctx.spark
        deadline = time.monotonic() + max(0.0, cfg.wait_baseline_seconds)
        try:
            if DeltaTable.isDeltaTable(spark, cfg.trending_baseline):
                self._record(status="existing", reason="baseline table already present")
                return
            while not self._stop.is_set() and time.monotonic() < deadline:
                if DeltaTable.isDeltaTable(spark, cfg.bronze_player_path):
                    break
                self._stop.wait(self._poll)
            if self._stop.is_set():
                self._record(status="stopped", reason="shutdown requested before build")
                return
            if not DeltaTable.isDeltaTable(spark, cfg.bronze_player_path):
                self._record(
                    status="skipped",
                    reason="bronze player table never appeared within the wait budget",
                )
                return
            catalog = cfg.resolved_catalog or cfg.catalog_path
            if not catalog or not os.path.exists(catalog):
                self._record(status="skipped", reason="catalogue snapshot not configured")
                return
            for attempt in range(1, self._max_attempts + 1):
                if self._stop.is_set():
                    self._record(status="stopped", reason="shutdown requested during build")
                    return
                try:
                    build_historical_baseline(
                        spark,
                        cfg.bronze_player_path,
                        catalog,
                        cfg.trending_baseline,
                        cfg.as_of,
                        window_minutes=cfg.trending_window_minutes,
                    )
                    self._record(
                        status="built",
                        built_at=_utcnow_iso(),
                        attempts=attempt,
                        window_minutes=cfg.trending_window_minutes,
                    )
                    return
                except Exception as exc:
                    LOG.warning("Q17 baseline build attempt %d failed: %s", attempt, exc)
                    self._stop.wait(min(10.0, self._poll * 2))
            self._record(status="failed", reason="baseline build exhausted attempts")
        except Exception as exc:  # pragma: no cover - defensive
            LOG.exception("Q17 baseline builder crashed")
            self._record(status="failed", reason=str(exc))


def resolve_catalog_path(cfg: PipelineConfig) -> str:
    """Use the configured catalogue snapshot or a run-scoped empty fallback."""
    if cfg.catalog_path and os.path.exists(cfg.catalog_path):
        return cfg.catalog_path
    os.makedirs(cfg.reference_dir, exist_ok=True)
    fallback = os.path.join(cfg.reference_dir, f"catalog_{cfg.as_of}.json")
    if not os.path.exists(fallback):
        with open(fallback, "w", encoding="utf-8") as handle:
            handle.write("[]\n")
        LOG.warning(
            "Catalogue snapshot %r not found; using empty catalogue %s. "
            "Session title enrichment and the Q17 baseline will be degraded.",
            cfg.catalog_path, fallback,
        )
    return fallback


def empty_baseline_frame(spark: Any, window_minutes: int) -> Any:
    """Schema-compatible empty baseline used until the real table exists."""
    schema = StructType([
        StructField("content_id", StringType(), True),
        StructField("language", StringType(), True),
        StructField("hour_of_day", IntegerType(), True),
        StructField(f"baseline_avg_{window_minutes}m_viewers", DoubleType(), True),
    ])
    return spark.createDataFrame([], schema)


def _catalog_language_frame(ctx: PipelineContext) -> Any:
    if "catalog_lang" not in ctx.shared:
        spark, cfg = ctx.spark, ctx.cfg
        catalog = cfg.resolved_catalog or cfg.catalog_path
        if catalog and os.path.exists(catalog):
            frame = (
                read_catalog_snapshot(spark, catalog)
                .select("content_id", F.element_at("languages", 1).alias("language"))
                .dropDuplicates(["content_id"])
            )
        else:
            frame = spark.createDataFrame([], "content_id string, language string")
        ctx.shared["catalog_lang"] = frame
    return ctx.shared["catalog_lang"]


def build_plays_streams(ctx: PipelineContext) -> tuple[Any, Any]:
    """Derive Q17 play rows and the live-DLQ invalid rows from player events.

    event_ts is client_ts when present and otherwise server_ts, matching the
    player clock-correction precedence used by the batch silver logic.
    Validation reason codes mirror the committed live DLQ contract:
    MISSING_OR_INVALID_EVENT_ID and INVALID_EVENT_TIMESTAMP.
    """
    if "plays_valid" in ctx.shared:
        return ctx.shared["plays_valid"], ctx.shared["plays_invalid"]
    spark, cfg = ctx.spark, ctx.cfg
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", cfg.bootstrap_servers)
        .option("subscribe", cfg.plays_topic)
        .option("startingOffsets", cfg.bronze_offsets)
        .option("includeHeaders", "true")
        .option("failOnDataLoss", "true")
        .load()
    )
    payload = F.from_json(
        F.col("value").cast("string"), MapType(StringType(), StringType())
    )
    base = raw.select(
        F.col("value").cast("string").alias("raw_value"),
        F.to_json(F.col("headers")).alias("kafka_headers_json"),
        F.col("key").cast("string").alias("kafka_key"),
        F.col("topic").alias("source_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.element_at(payload, "event_id").alias("event_id"),
        F.element_at(payload, "user_id").alias("user_id"),
        F.element_at(payload, "profile_id").alias("profile_id"),
        F.element_at(payload, "content_id").alias("content_id"),
        F.coalesce(
            F.element_at(payload, "client_ts"), F.element_at(payload, "server_ts")
        ).alias("event_ts"),
    ).withColumn(
        "reason_code",
        F.when(
            F.col("event_id").isNull()
            | (F.length(F.trim(F.col("event_id"))) == 0),
            F.lit("MISSING_OR_INVALID_EVENT_ID"),
        ).when(
            F.col("event_ts").isNull()
            | (F.length(F.trim(F.col("event_ts"))) == 0)
            | F.to_timestamp(F.col("event_ts")).isNull(),
            F.lit("INVALID_EVENT_TIMESTAMP"),
        ),
    )
    invalid = base.filter(F.col("reason_code").isNotNull())
    valid = (
        base.filter(F.col("reason_code").isNull())
        .select("event_id", "user_id", "profile_id", "content_id", "event_ts")
        .join(F.broadcast(_catalog_language_frame(ctx)), "content_id", "left")
        .select("event_id", "user_id", "profile_id", "content_id", "language", "event_ts")
    )
    ctx.shared["plays_valid"] = valid
    ctx.shared["plays_invalid"] = invalid
    return valid, invalid


def make_q17_batch_fn(ctx: PipelineContext) -> Callable[[Any, int], None]:
    """Q17 foreachBatch body with a TTL-cached baseline and empty fallback."""
    cfg = ctx.cfg

    state: dict[str, Any] = {"baseline": None, "loaded_at": 0.0}

    def batch_fn(batch_df: Any, batch_id: int) -> None:
        if batch_df.isEmpty():
            return
        spark = batch_df.sparkSession
        baseline_path = cfg.trending_baseline
        if DeltaTable.isDeltaTable(spark, baseline_path):
            if (
                state["baseline"] is None
                or (time.monotonic() - state["loaded_at"]) > 60.0
            ):
                state["baseline"] = spark.read.format("delta").load(baseline_path)
                state["loaded_at"] = time.monotonic()
            baseline_df = state["baseline"]
        else:
            baseline_df = empty_baseline_frame(spark, cfg.trending_window_minutes)
        _persist_and_recompute_trends(
            batch_df,
            batch_id,
            cfg.trending_live_events,
            cfg.trending_output,
            baseline_df,
            cfg.min_viewers,
            cfg.top_n,
            spark,
            cfg.trending_late_minutes,
            cfg.trending_window_minutes,
            f"{cfg.trending_slide_seconds} seconds",
            cfg.bootstrap_servers,
            cfg.trending_topic,
        )

    return batch_fn


def _start_bronze(ctx: PipelineContext, alias: str):
    return start_topic_query(
        ctx.spark,
        alias,
        SOURCE_TOPICS[alias],
        ctx.cfg.bootstrap_servers,
        ctx.cfg.bronze_base,
        ctx.cfg.checkpoint_root,
        ctx.cfg.bronze_offsets,
        ctx.cfg.max_offsets_per_trigger,
        "processing",
    )


def _start_dlq(ctx: PipelineContext, alias: str):
    return start_topic_validation(
        ctx.spark,
        alias,
        SOURCE_TOPICS[alias],
        ctx.cfg.bootstrap_servers,
        ctx.cfg.dlq_path,
        ctx.cfg.checkpoint_root,
        ctx.cfg.bronze_offsets,
        "processing",
    )


def _start_session(ctx: PipelineContext):
    cfg = ctx.cfg
    catalog = cfg.resolved_catalog or cfg.catalog_path
    if not catalog or not os.path.exists(catalog):
        raise FileNotFoundError(
            f"Catalogue snapshot not found for Q9 sessions: {catalog!r}"
        )
    sessions = build_session_stream(
        ctx.spark,
        cfg.bootstrap_servers,
        cfg.player_topic,
        catalog,
        cfg.session_watermark,
        cfg.session_gap,
        cfg.stateful_offsets,
    )
    return (
        sessions.writeStream.outputMode("append")
        .foreachBatch(
            lambda frame, batch_id: merge_sessions(frame, batch_id, cfg.sessions_output)
        )
        .option("checkpointLocation", os.path.join(cfg.checkpoint_root, "session_window_stream"))
        .queryName("streambharat_session_windows")
        .trigger(processingTime=f"{cfg.trigger_seconds} seconds")
        .start()
    )


def _q10_streams(ctx: PipelineContext) -> tuple[Any, Any]:
    if "q10" not in ctx.shared:
        cfg = ctx.cfg
        ctx.shared["q10"] = (
            read_break_stream(
                ctx.spark, cfg.bootstrap_servers, cfg.breaks_topic,
                cfg.stateful_offsets, cfg.ad_watermark,
            ),
            read_impression_stream(
                ctx.spark, cfg.bootstrap_servers, cfg.ads_impressions_topic,
                cfg.stateful_offsets, cfg.ad_watermark,
            ),
        )
    return ctx.shared["q10"]


def _start_ad_matched(ctx: PipelineContext):
    cfg = ctx.cfg
    breaks, impressions = _q10_streams(ctx)
    matched = build_matched_delivery(breaks, impressions, cfg.lateness_minutes)
    return (
        matched.writeStream.outputMode("append")
        .foreachBatch(lambda frame, batch_id: _merge_delivery(frame, batch_id, cfg.matched_output))
        .option("checkpointLocation", os.path.join(cfg.checkpoint_root, "ad_break_impression_join"))
        .queryName("streambharat_ad_break_impression_join")
        .trigger(processingTime=f"{cfg.trigger_seconds} seconds")
        .start()
    )


def _start_ad_orphan(ctx: PipelineContext):
    cfg = ctx.cfg
    breaks, impressions = _q10_streams(ctx)
    orphan = build_orphan_impressions(breaks, impressions, cfg.lateness_minutes)
    return (
        orphan.writeStream.outputMode("append")
        .foreachBatch(lambda frame, batch_id: _merge_delivery(frame, batch_id, cfg.orphan_output))
        .option("checkpointLocation", os.path.join(cfg.checkpoint_root, "orphan_impression_join"))
        .queryName("streambharat_orphan_impressions")
        .trigger(processingTime=f"{cfg.trigger_seconds} seconds")
        .start()
    )


def _start_q17_trending(ctx: PipelineContext):
    cfg = ctx.cfg
    valid, _invalid = build_plays_streams(ctx)
    return (
        valid.writeStream
        .foreachBatch(make_q17_batch_fn(ctx))
        .option("checkpointLocation", os.path.join(cfg.checkpoint_root, "kafka_q17"))
        .queryName("streambharat_kafka_q17_trending")
        .trigger(processingTime=f"{cfg.trigger_seconds} seconds")
        .start()
    )


def _start_q17_plays_dlq(ctx: PipelineContext):
    cfg = ctx.cfg
    invalid = build_plays_streams(ctx)[1]

    def quarantine(batch_df: Any, batch_id: int) -> None:
        rows = (
            batch_df.select(
                F.concat_ws(
                    ":",
                    F.col("source_topic"),
                    F.col("kafka_partition"),
                    F.col("kafka_offset"),
                ).alias("dlq_id"),
                "source_topic",
                "kafka_partition",
                "kafka_offset",
                "kafka_timestamp",
                "kafka_key",
                "kafka_headers_json",
                "raw_value",
                "reason_code",
            )
            .withColumn("batch_id", F.lit(str(batch_id)))
            .withColumn("quarantined_at", F.current_timestamp())
        )
        if rows.isEmpty():
            return
        # The stable source offset is the idempotency key for the Delta DLQ.
        _merge_live_dlq(ctx.spark, rows, cfg.live_plays_dlq_path)
        kafka_rows = rows.select(
            F.col("dlq_id").cast("string").alias("key"),
            F.to_json(
                F.struct(
                    "dlq_id", "source_topic", "kafka_partition", "kafka_offset",
                    "kafka_timestamp", "kafka_key", "kafka_headers_json",
                    "raw_value", "reason_code", "batch_id", "quarantined_at",
                )
            ).alias("value"),
        )
        (
            kafka_rows.write.format("kafka")
            .option("kafka.bootstrap.servers", cfg.bootstrap_servers)
            .option("topic", DLQ_TOPIC)
            .save()
        )

    return (
        invalid.writeStream.foreachBatch(quarantine)
        .option("checkpointLocation", os.path.join(ctx.cfg.checkpoint_root, "live_dlq_plays"))
        .queryName("streambharat_live_dlq_plays")
        .trigger(processingTime=f"{ctx.cfg.trigger_seconds} seconds")
        .start()
    )


def _start_q18_ad_pacing(ctx: PipelineContext):
    cfg = ctx.cfg
    if not os.path.exists(cfg.campaigns_path):
        raise FileNotFoundError(
            f"Ad campaign file not found for Q18 pacing: {cfg.campaigns_path!r}"
        )
    campaigns = (
        ctx.spark.read.option("header", True)
        .option("inferSchema", True)
        .csv(cfg.campaigns_path)
    )
    match_start = cfg.match_start or datetime.now(timezone.utc).replace(
        tzinfo=None
    ).isoformat(sep=" ")
    valid, _ = kafka_json_stream(
        ctx.spark,
        cfg.ads_impressions_topic,
        AD_SCHEMA,
        cfg.bootstrap_servers,
        "ads",
        cfg.bronze_offsets,
        start_dlq=False,
    )
    return (
        valid.writeStream.foreachBatch(
            lambda df, batch_id: _process_ads_batch(
                df, batch_id, ctx.spark, campaigns,
                cfg.q18_ledger, cfg.q18_cap_state, cfg.q18_spend_state,
                cfg.q18_capped, cfg.q18_alerts, match_start, cfg.match_hours,
                cfg.bootstrap_servers, cfg.alerts_topic,
            )
        )
        .option("checkpointLocation", os.path.join(cfg.checkpoint_root, "kafka_q18"))
        .queryName("streambharat_kafka_q18_ad_pacing")
        .trigger(processingTime=f"{cfg.trigger_seconds} seconds")
        .start()
    )


def _start_q18_ads_dlq(ctx: PipelineContext):
    cfg = ctx.cfg
    _, invalid_query = kafka_json_stream(
        ctx.spark,
        cfg.ads_impressions_topic,
        AD_SCHEMA,
        cfg.bootstrap_servers,
        "ads",
        cfg.bronze_offsets,
        dlq_path=cfg.live_ads_dlq_path,
        dlq_checkpoint=os.path.join(cfg.checkpoint_root, "dlq_live_ads"),
    )
    if invalid_query is None:
        raise RuntimeError("Q18 ad DLQ query was not started")
    return invalid_query


STARTERS: dict[str, Callable[[PipelineContext], Any]] = {
    **{
        f"bronze:{alias}": (lambda ctx, _alias=alias: _start_bronze(ctx, _alias))
        for alias in SOURCE_TOPICS
    },
    **{
        f"dlq:{alias}": (lambda ctx, _alias=alias: _start_dlq(ctx, _alias))
        for alias in SOURCE_TOPICS
    },
    "session": _start_session,
    "ad_matched": _start_ad_matched,
    "ad_orphan": _start_ad_orphan,
    "q17_trending": _start_q17_trending,
    "q17_plays_dlq": _start_q17_plays_dlq,
    "q18_ad_pacing": _start_q18_ad_pacing,
    "q18_ads_dlq": _start_q18_ads_dlq,
}


def install_signal_handlers(stop_event: threading.Event) -> None:
    """Idempotent termination handling: repeated signals never re-enter cleanup."""

    def handler(signum, _frame):
        if stop_event.is_set():
            return
        stop_event.set()
        LOG.warning("Received signal %s; deterministic shutdown sequence started", signum)

    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            signal.signal(sig, handler)
        except ValueError:  # pragma: no cover - non-main thread
            pass


def deterministic_shutdown(
    ctx: PipelineContext,
    queries: dict[str, Any],
    stop_event: threading.Event,
    exit_code: int,
    reporter: StatusReporter | None = None,
    baseline_builder: BaselineBuilder | None = None,
) -> None:
    """Producer-first stop contract, executed exactly once.

    Bounded drain -> stop each query once -> await actual termination under a
    budget -> drain/detach metrics while Spark is alive -> spark.stop() once ->
    truthful final status write.
    """
    if ctx.shutdown_done:
        return
    ctx.shutdown_done = True
    cfg = ctx.cfg
    ctx.status.set_phase("draining")
    ctx.status.publish(
        registry=ctx.registry, listener=ctx.listener,
        stop_requested=True, spark=ctx.spark,
    )
    if reporter is not None:
        stop_event.set()
        reporter.join(timeout=10.0)
    if cfg.drain_seconds > 0:
        LOG.info("Draining streaming queries for %.1fs before termination", cfg.drain_seconds)
        time.sleep(cfg.drain_seconds)

    for name, query in queries.items():
        try:
            if _safe_is_active(query):
                query.stop()
        except Exception as exc:
            LOG.exception("Stopping query %s failed", name)
            ctx.registry.mark_failed(name, f"stop failed: {exc}")

    deadline = time.monotonic() + max(0.0, cfg.stop_wait_seconds)
    for name, query in queries.items():
        while _safe_is_active(query) and time.monotonic() < deadline:
            time.sleep(0.5)
        if _safe_is_active(query):
            LOG.error("Query %s did not terminate within the %.1fs stop budget", name, cfg.stop_wait_seconds)
            ctx.registry.mark_failed(
                name, f"did not terminate within {cfg.stop_wait_seconds}s stop budget"
            )

    if baseline_builder is not None and baseline_builder.is_alive():
        baseline_builder.join(timeout=5.0)

    detach_streaming_metrics(ctx.spark, ctx.listener)

    try:
        ctx.spark.stop()
    except Exception:
        LOG.exception("spark.stop() failed")

    phase = "stopped" if exit_code == 0 else ("failed" if exit_code == 1 else "terminated")
    ctx.status.set_phase(phase)
    # Final publish reflects the real post-stop state (no queries active).
    ctx.registry.mark_stopped()
    ctx.status.publish(
        registry=ctx.registry, listener=ctx.listener,
        stop_requested=True, spark=None,
    )


def run_pipeline(cfg: PipelineConfig) -> int:
    stop_event = threading.Event()
    install_signal_handlers(stop_event)
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    registry = QueryRegistry(build_query_plan())
    status = PipelineStatusWriter(cfg.status_file, base={
        "run_id": cfg.run_id or os.path.basename(os.path.normpath(cfg.delta_root)),
        "pid": os.getpid(),
        "delta_root": cfg.delta_root,
        "checkpoint_root": cfg.checkpoint_root,
        "bootstrap_servers": cfg.bootstrap_servers,
        "as_of": cfg.as_of,
        "started_at": _utcnow_iso(),
        "expected_queries": EXPECTED_QUERY_COUNT,
        "paths": cfg.paths_manifest(),
    })

    spark = create_spark("StreamBharat-Live-Pipeline")
    ctx = PipelineContext(spark=spark, cfg=cfg, registry=registry, status=status)
    listener = attach_streaming_metrics(
        spark, cfg.bootstrap_servers, cfg.metrics_output,
        progress_callback=registry.mark_progress,
    )
    ctx.listener = listener

    queries: dict[str, Any] = {}
    reporter = StatusReporter(ctx, queries, stop_event, cfg.heartbeat_seconds)
    baseline_builder: BaselineBuilder | None = None
    exit_code = 0
    try:
        cfg.resolved_catalog = resolve_catalog_path(cfg)
        status.set_phase("starting")
        status.publish(registry=registry, listener=listener, spark=spark)
        reporter.start()

        for spec in build_query_plan():
            if stop_event.is_set():
                LOG.warning("Stop requested before starting %s", spec.name)
                break
            starter = STARTERS[spec.key]
            try:
                query = starter(ctx)
                queries[spec.name] = query
                registry.mark_started(spec.name)
                LOG.info("Started query %s (family=%s group=%d)", spec.name, spec.family, spec.group)
            except Exception as exc:
                registry.mark_failed(spec.name, f"starter failed: {exc}")
                LOG.exception("Starter failed for query %s", spec.name)
            if cfg.start_stagger_seconds > 0 and not stop_event.is_set():
                stop_event.wait(cfg.start_stagger_seconds)

        failed = [name for name, state in registry.snapshot().items() if state["error"]]
        status.set_phase("degraded" if failed else "running")
        status.set_extra("failed_starters", failed)
        status.publish(registry=registry, listener=listener, spark=spark)

        if cfg.build_baseline:
            baseline_builder = BaselineBuilder(ctx, stop_event)
            baseline_builder.start()

        while not stop_event.is_set():
            if queries and not any(_safe_is_active(q) for q in queries.values()):
                LOG.error("All started queries terminated unexpectedly")
                status.set_phase("terminated")
                status.set_extra("terminated_reason", "all queries inactive")
                status.publish(registry=registry, listener=listener, spark=spark)
                exit_code = 2
                break
            stop_event.wait(1.0)
    except Exception as exc:
        LOG.exception("Live pipeline error")
        status.set_extra("pipeline_error", str(exc))
        status.set_phase("failed")
        exit_code = 1
    finally:
        deterministic_shutdown(
            ctx, queries, stop_event, exit_code,
            reporter=reporter, baseline_builder=baseline_builder,
        )
    return exit_code


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--delta-root", required=True,
                        help="Run-scoped Delta root; all outputs and checkpoints live under it")
    parser.add_argument("--bootstrap-servers",
                        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    parser.add_argument("--status-file", default=None)
    parser.add_argument("--checkpoint-root", default=None)
    parser.add_argument("--catalog", default=None,
                        help="Catalogue snapshot JSON used by Q9/Q17 enrichment and the baseline")
    parser.add_argument("--campaigns", default="data/raw/ads/ad_campaigns.csv")
    parser.add_argument("--as-of", default=None)
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--bronze-offsets", choices=["earliest", "latest"], default="earliest")
    parser.add_argument("--stateful-offsets", choices=["earliest", "latest"], default="latest")
    parser.add_argument("--trigger-seconds", type=int, default=10)
    parser.add_argument("--start-stagger-seconds", type=float, default=1.0)
    parser.add_argument("--drain-seconds", type=float, default=30.0)
    parser.add_argument("--stop-wait-seconds", type=float, default=60.0)
    parser.add_argument("--heartbeat-seconds", type=float, default=5.0)
    parser.add_argument("--max-offsets-per-trigger", type=int, default=50000)
    parser.add_argument("--ad-watermark", default="45 minutes")
    parser.add_argument("--lateness-minutes", type=int, default=15)
    parser.add_argument("--session-watermark", default="12 minutes")
    parser.add_argument("--session-gap", default="30 minutes")
    parser.add_argument("--trending-window-minutes", type=int, default=5)
    parser.add_argument("--trending-slide-seconds", type=int, default=30)
    parser.add_argument("--trending-late-minutes", type=int, default=12)
    parser.add_argument("--min-viewers", type=int, default=1)
    parser.add_argument("--top-n", type=int, default=10)
    parser.add_argument("--match-start", default=None)
    parser.add_argument("--match-hours", type=float, default=3.0)
    parser.add_argument("--plays-topic", default="ott.player.events")
    parser.add_argument("--ads-impressions-topic", default="ott.ads.impressions")
    parser.add_argument("--breaks-topic", default="ott.ads.breaks")
    parser.add_argument("--player-topic", default="ott.player.events")
    parser.add_argument("--wait-baseline-seconds", type=float, default=900.0)
    parser.add_argument("--no-baseline", action="store_true",
                        help="Skip the Q17 historical baseline builder")
    parser.add_argument("--print-plan", action="store_true",
                        help="Print the 21-query plan as JSON and exit (no Spark session)")
    return parser


def config_from_args(args: argparse.Namespace) -> PipelineConfig:
    return PipelineConfig(
        delta_root=args.delta_root,
        bootstrap_servers=args.bootstrap_servers,
        status_file=args.status_file,
        checkpoint_root=args.checkpoint_root,
        catalog_path=args.catalog,
        campaigns_path=args.campaigns,
        as_of=args.as_of,
        run_id=args.run_id,
        bronze_offsets=args.bronze_offsets,
        stateful_offsets=args.stateful_offsets,
        trigger_seconds=args.trigger_seconds,
        start_stagger_seconds=args.start_stagger_seconds,
        drain_seconds=args.drain_seconds,
        stop_wait_seconds=args.stop_wait_seconds,
        heartbeat_seconds=args.heartbeat_seconds,
        max_offsets_per_trigger=args.max_offsets_per_trigger,
        ad_watermark=args.ad_watermark,
        lateness_minutes=args.lateness_minutes,
        session_watermark=args.session_watermark,
        session_gap=args.session_gap,
        trending_window_minutes=args.trending_window_minutes,
        trending_slide_seconds=args.trending_slide_seconds,
        trending_late_minutes=args.trending_late_minutes,
        min_viewers=args.min_viewers,
        top_n=args.top_n,
        match_start=args.match_start,
        match_hours=args.match_hours,
        plays_topic=args.plays_topic,
        ads_impressions_topic=args.ads_impressions_topic,
        breaks_topic=args.breaks_topic,
        player_topic=args.player_topic,
        wait_baseline_seconds=args.wait_baseline_seconds,
        build_baseline=not args.no_baseline,
    )


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.print_plan:
        plan = [
            {"key": spec.key, "name": spec.name, "family": spec.family, "group": spec.group}
            for spec in build_query_plan()
        ]
        print(json.dumps({"expected_queries": EXPECTED_QUERY_COUNT, "plan": plan}, indent=2))
        return 0
    return run_pipeline(config_from_args(args))


if __name__ == "__main__":
    sys.exit(main())