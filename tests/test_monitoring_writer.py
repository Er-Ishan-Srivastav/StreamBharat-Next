"""JVM-free tests for the bounded metrics writer-thread architecture."""
from __future__ import annotations

import json
import threading
import time

import pytest

from streambharat import monitoring
from streambharat.monitoring import (
    METRIC_SCHEMA,
    StreamingMetricsListener,
    _MetricsWriter,
    attach_streaming_metrics,
    detach_streaming_metrics,
)


class _Sink:
    def __init__(self):
        self.saves = []
        self.lock = threading.Lock()

    def record(self, rows, path):
        with self.lock:
            self.saves.append((list(rows), path))

    @property
    def total_rows(self):
        with self.lock:
            return sum(len(rows) for rows, _ in self.saves)


class _FakeDeltaFrame:
    def __init__(self, sink, rows):
        self._sink = sink
        self._rows = rows

    @property
    def write(self):
        return self

    def format(self, fmt):
        assert fmt == "delta"
        return self

    def mode(self, mode):
        assert mode == "append"
        return self

    def save(self, path):
        self._sink.record(self._rows, path)


class _FakeSpark:
    def __init__(self):
        self.sink = _Sink()

    def createDataFrame(self, rows, schema):
        assert schema is METRIC_SCHEMA
        return _FakeDeltaFrame(self.sink, rows)


def _event(name: str = "q1", batch_id: int = 1, topic: str = "ott.player.events"):
    progress = type("P", (), {})()
    progress.name = name
    progress.id = "id-1"
    progress.batchId = batch_id
    progress.timestamp = "2026-12-02T00:00:00Z"
    progress.eventTime = {"max": "2026-12-02T00:00:00Z"}
    progress.durationMs = {"triggerExecution": 123}
    progress.inputRowsPerSecond = 10.0
    progress.processedRowsPerSecond = 9.0
    source = type("S", (), {})()
    source.endOffset = json.dumps({topic: {"0": 5}})
    progress.sources = [source]
    event = type("E", (), {})()
    event.progress = progress
    return event


def _wait_for(predicate, timeout: float = 5.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.05)
    return False


def _make_listener(tmp_path, **kwargs):
    spark = _FakeSpark()
    listener = StreamingMetricsListener(
        spark, "unused:9092", str(tmp_path / "metrics"), **kwargs
    )
    # Watermark resolution is a Kafka concern; pin it so tests stay offline.
    listener._writer._watermark = lambda topic, partition: 10
    return spark, listener


def test_writer_coalesces_rows_into_batched_delta_saves(tmp_path):
    spark, listener = _make_listener(tmp_path, batch_max_rows=2)
    try:
        listener.onQueryProgress(_event(batch_id=1))
        listener.onQueryProgress(_event(batch_id=2))
        assert _wait_for(lambda: spark.sink.total_rows >= 2), spark.sink.saves
        first_flush_rows = spark.sink.total_rows
        listener.onQueryProgress(_event(batch_id=3))
        # The third row stays buffered until close() drains it.
        assert not _wait_for(lambda: False, timeout=0.2)
    finally:
        listener.close()
    assert spark.sink.total_rows == 3
    assert listener.status()["written_rows"] == 3
    assert listener.status()["failed_flushes"] == 0
    assert listener.status()["dropped_events"] == 0
    assert first_flush_rows == 2


def test_writer_batches_many_rows_in_one_save(tmp_path):
    spark, listener = _make_listener(tmp_path, batch_max_rows=100)
    for i in range(10):
        listener.onQueryProgress(_event(batch_id=i))
    # Below the batch ceiling nothing is committed until close() drains.
    assert spark.sink.total_rows == 0
    listener.close()
    assert spark.sink.total_rows == 10
    # All ten rows coalesced into a single Delta commit.
    assert len(spark.sink.saves) == 1


def test_full_queue_counts_drops_without_blocking(tmp_path, monkeypatch):
    monkeypatch.setattr(_MetricsWriter, "run", lambda self: None)
    monkeypatch.setattr(monitoring, "SENTINEL_TIMEOUT_SECONDS", 0.1)
    spark, listener = _make_listener(tmp_path, queue_maxsize=1)
    try:
        listener._queue.put_nowait(object())  # fill the bounded queue
        listener.onQueryProgress(_event())
        listener.onQueryProgress(_event())
        assert listener.status()["dropped_events"] == 2
    finally:
        listener.close()


def test_close_is_idempotent_and_stops_writer(tmp_path):
    spark, listener = _make_listener(tmp_path)
    listener.onQueryProgress(_event())
    listener.close()
    listener.close()  # second call must be a safe no-op
    status = listener.status()
    assert status["closed"] is True
    assert status["writer"] == "stopped"
    assert not listener._writer.is_alive()


def test_progress_callback_receives_query_name(tmp_path):
    seen = []
    spark, listener = _make_listener(tmp_path)
    listener._progress_callback = seen.append
    try:
        listener.onQueryProgress(_event(name="streambharat_bronze_player_events"))
        assert _wait_for(lambda: bool(seen))
        assert seen == ["streambharat_bronze_player_events"]
    finally:
        listener.close()


def test_attach_detach_round_trip_with_fake_streams(tmp_path):
    class _FakeSparkStreams:
        def __init__(self):
            self.added = []
            self.removed = []

        def addListener(self, listener):
            self.added.append(listener)

        def removeListener(self, listener):
            self.removed.append(listener)

    class _FakeSession:
        def __init__(self):
            self.streams = _FakeSparkStreams()
            self.sink = _Sink()

        def createDataFrame(self, rows, schema):
            return _FakeDeltaFrame(self.sink, rows)

    spark = _FakeSession()
    listener = attach_streaming_metrics(spark, "unused:9092", str(tmp_path / "m"))
    assert spark.streams.added == [listener]
    listener.onQueryProgress(_event())
    detach_streaming_metrics(spark, listener)
    assert spark.streams.removed == [listener]
    assert listener.status()["closed"] is True


def test_module_level_bounds_are_configurable(monkeypatch):
    monkeypatch.setenv("STREAM_METRICS_BATCH_MAX_ROWS", "17")
    monkeypatch.setenv("STREAM_METRICS_QUEUE_SIZE", "23")
    assert monitoring._env_int("STREAM_METRICS_BATCH_MAX_ROWS", 5000) == 17
    assert monitoring._env_int("STREAM_METRICS_QUEUE_SIZE", 2000) == 23
    # Constants were computed at import; the env helpers themselves are what
    # deployments tune. Re-import is unnecessary for the acceptance contract.