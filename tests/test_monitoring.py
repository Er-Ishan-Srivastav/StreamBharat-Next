import json

from streambharat.monitoring import parse_end_offsets


def test_parse_kafka_end_offsets_returns_topic_partition_next_offset():
    raw = json.dumps({
        "ott.player.events": {"0": 10, "1": 25},
        "ott.billing.subscr": {"2": 99},
    })
    assert parse_end_offsets(raw) == [
        ("ott.player.events", 0, 10),
        ("ott.player.events", 1, 25),
        ("ott.billing.subscr", 2, 99),
    ]


def test_parse_kafka_end_offsets_ignores_invalid_values():
    assert parse_end_offsets(None) == []
    assert parse_end_offsets("not-json") == []
    assert parse_end_offsets({"topic": {"bad": "offset", "0": 5}}) == [
        ("topic", 0, 5)
    ]



class _FakeSparkStreams:
    def __init__(self):
        self.removed = []

    def removeListener(self, listener):
        self.removed.append(listener)


class _FakeSpark:
    def __init__(self):
        self.streams = _FakeSparkStreams()


def test_listener_close_waits_for_inflight_callback_and_rejects_new_callbacks():
    import threading
    import time

    from streambharat.monitoring import StreamingMetricsListener, detach_streaming_metrics

    listener = StreamingMetricsListener.__new__(StreamingMetricsListener)
    listener._callback_condition = threading.Condition()
    listener._accepting_callbacks = True
    listener._active_callbacks = 1
    spark = _FakeSpark()
    detached = threading.Event()

    def close_listener():
        detach_streaming_metrics(spark, listener)
        detached.set()

    closer = threading.Thread(target=close_listener, daemon=True)
    closer.start()
    time.sleep(0.05)
    assert not detached.is_set()

    with listener._callback_condition:
        listener._active_callbacks -= 1
        listener._callback_condition.notify_all()

    closer.join(timeout=1)
    assert detached.is_set()
    assert spark.streams.removed == [listener]

    calls = []
    listener._handle_query_progress = lambda _event: calls.append("called")
    listener.onQueryProgress(object())
    assert calls == []


def test_detach_streaming_metrics_accepts_none_listener():
    from streambharat.monitoring import detach_streaming_metrics

    spark = _FakeSpark()
    detach_streaming_metrics(spark, None)
    assert spark.streams.removed == []
