"""Structured Streaming progress, Kafka partition lag and event freshness metrics.

Telemetry design (Phase 2/3 stabilization):

* ``onQueryProgress`` callbacks only parse the progress event and enqueue a
  compact metric event into a bounded queue. They never call Kafka and never
  write Delta. Previously every progress event performed up to one blocking
  ``get_watermark_offsets`` call per topic/partition (up to 22 x 3s) plus a
  synchronous Delta commit on Spark's listener thread; with 21 concurrent
  queries that serialized and starved the business streaming queries.
* A dedicated daemon writer thread resolves Kafka high watermarks (with a
  per topic/partition TTL cache so repeated lookups within the TTL are free),
  coalesces metric rows into batches (default maximum 5,000 rows or a bounded
  flush interval) and performs one Delta append per flush.
* ``close()`` is idempotent and fully bounded: it stops accepting callbacks,
  waits a bounded time for in-flight callbacks, drains the queue with a
  bounded window, joins the writer thread with a bounded timeout and then
  forces termination. Queued work that cannot be accepted is counted in
  ``dropped_events`` instead of blocking or crashing the pipeline.
* ``status()`` reports truthful runtime state (writer alive, pending rows,
  dropped events, flush/failure counters, last flush timestamp) for the live
  pipeline status file.

All bounds are configurable through environment variables so acceptance runs
can tighten them without code changes.
"""
from __future__ import annotations

import json
import logging
import os
import queue
import threading
import time
from datetime import datetime, timezone
from typing import Any, Callable

from pyspark.sql.streaming import StreamingQueryListener
from pyspark.sql.types import (
    DoubleType, LongType, StringType, StructField, StructType, TimestampType,
)

LOG = logging.getLogger("streambharat.monitoring")

METRIC_SCHEMA = StructType([
    StructField("metric_ts", TimestampType(), False),
    StructField("query_name", StringType(), False),
    StructField("topic", StringType(), True),
    StructField("batch_id", LongType(), True),
    StructField("input_rows_per_second", DoubleType(), True),
    StructField("processed_rows_per_second", DoubleType(), True),
    StructField("batch_duration_ms", LongType(), True),
    StructField("event_time_max", TimestampType(), True),
    StructField("consumer_lag", LongType(), True),
    StructField("freshness_seconds", DoubleType(), True),
])


def _env_float(name: str, default: float) -> float:
    try:
        return float(os.getenv(name, "") or default)
    except (TypeError, ValueError):
        return default


def _env_int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, "") or default)
    except (TypeError, ValueError):
        return default


# Bounded telemetry knobs (documented defaults; overridable per run).
QUEUE_MAXSIZE = _env_int("STREAM_METRICS_QUEUE_SIZE", 2000)
BATCH_MAX_ROWS = _env_int("STREAM_METRICS_BATCH_MAX_ROWS", 5000)
FLUSH_INTERVAL_SECONDS = _env_float("STREAM_METRICS_FLUSH_SECONDS", 10.0)
WATERMARK_TTL_SECONDS = _env_float("STREAM_METRICS_WATERMARK_TTL_SECONDS", 5.0)
WATERMARK_TIMEOUT_SECONDS = _env_int("STREAM_METRICS_WATERMARK_TIMEOUT_SECONDS", 3)
CLOSE_WAIT_SECONDS = _env_float("STREAM_METRICS_CLOSE_WAIT_SECONDS", 30.0)
DRAIN_SECONDS = _env_float("STREAM_METRICS_DRAIN_SECONDS", 90.0)
JOIN_SECONDS = _env_float("STREAM_METRICS_JOIN_SECONDS", 15.0)
SENTINEL_TIMEOUT_SECONDS = _env_float("STREAM_METRICS_SENTINEL_TIMEOUT_SECONDS", 5.0)

_DRAIN_SENTINEL = object()


def parse_end_offsets(value: Any) -> list[tuple[str, int, int]]:
    """Parse Spark Kafka endOffset JSON into (topic, partition, next_offset) rows."""
    if not value:
        return []
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except (TypeError, ValueError):
            return []
    rows = []
    if not isinstance(value, dict):
        return rows
    for topic, partitions in value.items():
        if not isinstance(partitions, dict):
            continue
        for partition, offset in partitions.items():
            try:
                rows.append((str(topic), int(partition), int(offset)))
            except (TypeError, ValueError):
                continue
    return rows


def _parse_timestamp(value: Any):
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        if parsed.tzinfo is not None:
            parsed = parsed.astimezone(timezone.utc).replace(tzinfo=None)
        return parsed
    except (TypeError, ValueError):
        return None


class _MetricsWriter(threading.Thread):
    """Bounded writer thread: resolves lag, coalesces rows, commits Delta.

    Runs as a daemon so a stuck Delta commit can never prevent interpreter
    exit; ``close()`` on the listener bounds how long shutdown waits for it.
    """

    def __init__(
        self,
        spark,
        bootstrap_servers: str,
        output_path: str,
        source_queue: "queue.Queue",
        batch_max_rows: int = BATCH_MAX_ROWS,
        flush_interval_seconds: float = FLUSH_INTERVAL_SECONDS,
        watermark_ttl_seconds: float = WATERMARK_TTL_SECONDS,
        watermark_timeout_seconds: int = WATERMARK_TIMEOUT_SECONDS,
    ):
        super().__init__(name="streambharat-metrics-writer", daemon=True)
        self._spark = spark
        self._bootstrap_servers = bootstrap_servers
        self._output_path = output_path
        self._queue = source_queue
        self._batch_max_rows = max(1, int(batch_max_rows))
        self._flush_interval = max(0.1, float(flush_interval_seconds))
        self._watermark_ttl = max(0.0, float(watermark_ttl_seconds))
        self._watermark_timeout = max(1, int(watermark_timeout_seconds))
        self._drain_event = threading.Event()
        self._stop_now = False
        self._buffer: list[tuple] = []
        self._buffer_deadline: float | None = None
        self._watermark_cache: dict[tuple[str, int], tuple[float, int | None]] = {}
        self._consumer = None
        self._lock = threading.Lock()
        # Truthful counters surfaced through listener.status().
        self.written_rows = 0
        self.flushes = 0
        self.failed_flushes = 0
        self.dropped_rows = 0
        self.watermark_failures = 0
        self.last_flush_ts: datetime | None = None

    # -- lifecycle -------------------------------------------------------
    def request_drain(self) -> None:
        self._drain_event.set()

    def request_stop(self) -> None:
        self._stop_now = True
        self._drain_event.set()

    def run(self) -> None:
        try:
            self._loop()
        except Exception:  # pragma: no cover - defensive; writer must not die silently
            LOG.exception("Metrics writer thread crashed")
        finally:
            self._close_consumer()

    def _loop(self) -> None:
        while True:
            item = None
            try:
                item = self._queue.get(timeout=1.0)
            except queue.Empty:
                item = None
            if item is _DRAIN_SENTINEL:
                self._drain_event.set()
                item = None
            if item is not None:
                try:
                    self._extend_buffer(item)
                except Exception:
                    LOG.exception("Could not resolve metric event; dropping it")
                    with self._lock:
                        self.dropped_rows += 1

            draining = self._drain_event.is_set()
            queue_empty = True
            if draining:
                # Consume everything already queued before the final flush.
                while True:
                    try:
                        queued = self._queue.get_nowait()
                    except queue.Empty:
                        break
                    if queued is _DRAIN_SENTINEL:
                        continue
                    try:
                        self._extend_buffer(queued)
                    except Exception:
                        LOG.exception("Could not resolve queued metric event")
                        with self._lock:
                            self.dropped_rows += 1
                queue_empty = self._queue.empty()

            if self._stop_now:
                self._flush(force=True)
                return
            if draining and queue_empty:
                self._flush(force=True)
                return
            if self._buffer:
                now = time.monotonic()
                if self._buffer_deadline is None:
                    self._buffer_deadline = now + self._flush_interval
                if len(self._buffer) >= self._batch_max_rows or now >= self._buffer_deadline:
                    self._flush(force=False)

    # -- metric resolution -------------------------------------------------
    def _extend_buffer(self, item: tuple) -> None:
        rows = self._resolve_rows(item)
        if not rows:
            return
        with self._lock:
            self._buffer.extend(rows)

    def _resolve_rows(self, item: tuple) -> list[tuple]:
        (metric_ts, query_name, batch_id, input_rps, processed_rps,
         duration_ms, event_time, freshness, offsets) = item
        topic_lags: dict[str, int] = {}
        topic_lag_complete: dict[str, bool] = {}
        for topic, partition, processed_end_offset in offsets:
            high_watermark = self._watermark(topic, partition)
            if high_watermark is None:
                topic_lag_complete[topic] = False
                continue
            lag = max(int(high_watermark) - int(processed_end_offset), 0)
            topic_lags[topic] = topic_lags.get(topic, 0) + lag
            topic_lag_complete.setdefault(topic, True)
        rows = []
        for topic, lag_sum in topic_lags.items():
            rows.append((
                metric_ts,
                query_name,
                topic,
                batch_id,
                input_rps,
                processed_rps,
                duration_ms,
                event_time,
                lag_sum if topic_lag_complete.get(topic, False) else None,
                freshness,
            ))
        return rows

    def _ensure_consumer(self):
        if self._consumer is None:
            from confluent_kafka import Consumer

            self._consumer = Consumer({
                "bootstrap.servers": self._bootstrap_servers,
                "group.id": "streambharat-stream-metrics",
                "enable.auto.commit": False,
                "enable.partition.eof": True,
            })
        return self._consumer

    def _watermark(self, topic: str, partition: int) -> int | None:
        """High watermark with a TTL cache so 21 queries do not hammer the broker."""
        key = (topic, partition)
        now = time.monotonic()
        cached = self._watermark_cache.get(key)
        if cached is not None and (now - cached[0]) < self._watermark_ttl:
            return cached[1]
        value: int | None = None
        try:
            from confluent_kafka import TopicPartition

            _, high_watermark = self._ensure_consumer().get_watermark_offsets(
                TopicPartition(topic, partition),
                timeout=self._watermark_timeout,
                cached=False,
            )
            value = int(high_watermark)
        except Exception as exc:
            # Broker metadata may be unavailable during recovery; cache the miss
            # for the TTL window instead of retrying per progress event.
            self.watermark_failures += 1
            LOG.debug("Could not obtain Kafka watermark for %s-%s: %s", topic, partition, exc)
        self._watermark_cache[key] = (now, value)
        return value

    def _close_consumer(self) -> None:
        if self._consumer is not None:
            try:
                self._consumer.close()
            except Exception:  # pragma: no cover
                pass
            self._consumer = None

    # -- Delta persistence ---------------------------------------------------
    def _flush(self, force: bool) -> None:
        with self._lock:
            rows = self._buffer
            self._buffer = []
            self._buffer_deadline = None
        if not rows:
            return
        try:
            (
                self._spark.createDataFrame(rows, METRIC_SCHEMA)
                .write.format("delta")
                .mode("append")
                .save(self._output_path)
            )
            with self._lock:
                self.written_rows += len(rows)
                self.flushes += 1
                self.last_flush_ts = datetime.now(timezone.utc).replace(tzinfo=None)
        except Exception:
            # Monitoring must never terminate the business stream; a failed
            # flush drops only its own buffered rows and is counted.
            with self._lock:
                self.failed_flushes += 1
                self.dropped_rows += len(rows)
            LOG.exception("Failed to persist %d Structured Streaming metric rows", len(rows))

    def pending(self) -> int:
        try:
            return self._queue.qsize()
        except (AttributeError, ValueError):  # pragma: no cover
            return -1

    def buffered(self) -> int:
        with self._lock:
            return len(self._buffer)


class StreamingMetricsListener(StreamingQueryListener):
    """Append progress/lag rows to a Delta metrics table from a writer thread.

    Spark's Kafka source records offsets in its streaming progress, not a
    normal Kafka consumer group. Lag is therefore computed as broker high
    watermark minus Spark's processed end offset for that topic/partition;
    the resolution happens off the listener thread.
    """

    def __init__(
        self,
        spark,
        bootstrap_servers: str,
        output_path: str = "lake/gold/stream_metrics",
        progress_callback: Callable[[str], None] | None = None,
        queue_maxsize: int | None = None,
        batch_max_rows: int | None = None,
    ):
        super().__init__()
        self._spark_session = spark
        self.bootstrap_servers = bootstrap_servers
        self.output_path = output_path
        self._progress_callback = progress_callback
        self._callback_condition = threading.Condition()
        self._accepting_callbacks = True
        self._active_callbacks = 0
        self._closed = False
        self._close_lock = threading.Lock()
        self._dropped_events = 0
        self._queue: "queue.Queue" = queue.Queue(
            maxsize=max(1, int(queue_maxsize if queue_maxsize is not None else QUEUE_MAXSIZE))
        )
        self._writer = _MetricsWriter(
            spark,
            bootstrap_servers,
            output_path,
            self._queue,
            batch_max_rows=int(
                batch_max_rows if batch_max_rows is not None else BATCH_MAX_ROWS
            ),
        )
        self._writer.start()

    # -- listener callbacks (non-blocking) ----------------------------------
    def onQueryStarted(self, event) -> None:
        LOG.info("Streaming query started: %s", getattr(event, "name", event.id))

    def onQueryProgress(self, event) -> None:
        with self._callback_condition:
            if not self._accepting_callbacks:
                return
            self._active_callbacks += 1
        try:
            self._handle_query_progress(event)
        finally:
            with self._callback_condition:
                self._active_callbacks -= 1
                self._callback_condition.notify_all()

    def _handle_query_progress(self, event) -> None:
        try:
            progress = event.progress
            offsets = []
            for source in progress.sources:
                offsets.extend(parse_end_offsets(source.endOffset))
            if not offsets:
                return

            metric_ts = (
                _parse_timestamp(progress.timestamp)
                or datetime.now(timezone.utc).replace(tzinfo=None)
            )
            event_time = _parse_timestamp((progress.eventTime or {}).get("max"))
            now = datetime.now(timezone.utc).replace(tzinfo=None)
            freshness = (
                max((now - event_time).total_seconds(), 0.0)
                if event_time is not None else None
            )
            duration_map = progress.durationMs or {}
            trigger_duration = int(duration_map.get("triggerExecution", 0) or 0)
            query_name = progress.name or str(progress.id)

            item = (
                metric_ts,
                query_name,
                int(progress.batchId),
                float(progress.inputRowsPerSecond or 0.0),
                float(progress.processedRowsPerSecond or 0.0),
                trigger_duration,
                event_time,
                freshness,
                offsets,
            )
            try:
                self._queue.put_nowait(item)
            except queue.Full:
                # Bounded memory wins over completeness: count and drop.
                self._dropped_events += 1
                if self._dropped_events % 100 == 1:
                    LOG.warning(
                        "Metrics queue full; dropped %d metric events so far",
                        self._dropped_events,
                    )
                return

            if self._progress_callback is not None:
                try:
                    self._progress_callback(query_name)
                except Exception:
                    LOG.exception("Metrics progress callback failed for %s", query_name)
        except Exception:
            # Monitoring must not terminate the business stream if metrics
            # cannot be parsed or enqueued.
            LOG.exception("Failed to process Structured Streaming progress metrics")

    def onQueryTerminated(self, event) -> None:
        LOG.info("Streaming query terminated: %s", getattr(event, "id", "unknown"))

    def onQueryIdle(self, event) -> None:
        return None

    # -- bounded, idempotent shutdown ----------------------------------------
    def close(self) -> None:
        """Reject new callbacks, drain queued metrics and stop the writer.

        Safe to call repeatedly. Every wait is bounded; a writer that cannot
        be joined within the bounds is logged and left as a daemon thread so
        pipeline shutdown always completes. Tolerates partially initialized
        instances (e.g. constructed via ``__new__`` in tests).
        """
        # Tolerate instances constructed without __init__ (existing unit tests
        # build listeners via __new__ and set only the callback fields).
        close_lock = getattr(self, "_close_lock", None)
        if close_lock is None:
            close_lock = threading.Lock()
            self._close_lock = close_lock
        with close_lock:
            if getattr(self, "_closed", False):
                return
            self._closed = True

        condition = getattr(self, "_callback_condition", None)
        if condition is not None:
            with condition:
                self._accepting_callbacks = False
                deadline = time.monotonic() + CLOSE_WAIT_SECONDS
                while getattr(self, "_active_callbacks", 0) > 0:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        LOG.warning(
                            "Timed out after %.1fs waiting for %d in-flight metric callbacks",
                            CLOSE_WAIT_SECONDS, getattr(self, "_active_callbacks", 0),
                        )
                        break
                    condition.wait(remaining)

        writer = getattr(self, "_writer", None)
        writer_queue = getattr(self, "_queue", None)
        if writer is None or writer_queue is None:
            return
        try:
            writer_queue.put(_DRAIN_SENTINEL, timeout=SENTINEL_TIMEOUT_SECONDS)
        except queue.Full:
            pass
        writer.request_drain()
        writer.join(timeout=DRAIN_SECONDS)
        if writer.is_alive():
            LOG.warning(
                "Metrics writer did not drain within %.1fs; forcing termination",
                DRAIN_SECONDS,
            )
            writer.request_stop()
            writer.join(timeout=JOIN_SECONDS)
            if writer.is_alive():
                LOG.warning("Metrics writer thread still alive after forced stop")

    def status(self) -> dict:
        """Truthful writer/queue state for the pipeline status file."""
        writer = getattr(self, "_writer", None)
        if writer is None:
            return {"writer": "unavailable", "closed": bool(getattr(self, "_closed", False))}
        return {
            "writer": "running" if writer.is_alive() else "stopped",
            "closed": bool(getattr(self, "_closed", False)),
            "queue_pending": writer.pending(),
            "buffered_rows": writer.buffered(),
            "written_rows": writer.written_rows,
            "flushes": writer.flushes,
            "failed_flushes": writer.failed_flushes,
            "dropped_events": int(getattr(self, "_dropped_events", 0)),
            "dropped_rows": writer.dropped_rows,
            "watermark_failures": writer.watermark_failures,
            "last_flush_ts": (
                writer.last_flush_ts.isoformat() if writer.last_flush_ts else None
            ),
            "output_path": self.output_path,
        }


def detach_streaming_metrics(spark, listener) -> None:
    """Drain callbacks and detach the listener before Spark shuts down."""
    if listener is None:
        return
    listener.close()
    spark.streams.removeListener(listener)


def attach_streaming_metrics(
    spark,
    bootstrap_servers: str | None = None,
    output_path: str = "lake/gold/stream_metrics",
    progress_callback: Callable[[str], None] | None = None,
    queue_maxsize: int | None = None,
    batch_max_rows: int | None = None,
) -> StreamingMetricsListener:
    servers = bootstrap_servers or os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    listener = StreamingMetricsListener(
        spark,
        servers,
        output_path,
        progress_callback=progress_callback,
        queue_maxsize=queue_maxsize,
        batch_max_rows=batch_max_rows,
    )
    spark.streams.addListener(listener)
    return listener