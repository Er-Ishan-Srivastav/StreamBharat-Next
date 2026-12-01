import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datetime import datetime, timezone
from pathlib import Path
import json

from producers.live_seven_feed import (
    LiveEventGenerator,
    JsonlSink,
    PARTITION_KEYS,
    TOPICS,
    build_parser,
)


def test_live_generator_emits_all_seven_feed_contracts_with_timezone_offsets():
    fixed = datetime(2026, 12, 1, 9, 0, tzinfo=timezone.utc)
    generator = LiveEventGenerator(123, clock=lambda: fixed)
    rows = generator.batch(1000)
    feeds = {feed for feed, _, _ in rows}
    assert feeds == set(TOPICS)
    for feed, key, event in rows:
        assert event["synthetic"] is True
        assert event[PARTITION_KEYS[feed]] == key
        required = {
            "player": {"event_id", "user_id", "profile_id", "device_id", "content_id", "event_type", "server_ts"},
            "subscriptions": {"user_id", "event_type", "plan", "event_ts"},
            "settlements": {"gateway", "user_id", "amount_inr", "settled_ts", "event_type"},
            "search": {"search_id", "profile_id", "query_text", "results_count", "ts"},
            "ratings": {"rating_id", "profile_id", "content_id", "rating", "ts"},
            "ad_breaks": {"break_id", "user_id", "profile_id", "content_id", "break_ts", "filled"},
            "impressions": {"impression_id", "user_id", "profile_id", "content_id", "campaign_id", "ad_break_ts", "duration_sec", "completed", "cpm_inr"},
        }
        assert required[feed].issubset(event)
        timestamp_keys = {
            "player": "server_ts", "subscriptions": "event_ts",
            "settlements": "settled_ts", "search": "ts", "ratings": "ts",
            "ad_breaks": "break_ts", "impressions": "ad_break_ts",
        }
        timestamp = datetime.fromisoformat(event[timestamp_keys[feed]])
        assert timestamp.utcoffset() is not None


def test_live_generator_is_seed_deterministic_when_clock_is_fixed():
    fixed = datetime(2026, 12, 1, 9, 0, tzinfo=timezone.utc)
    a = LiveEventGenerator(77, clock=lambda: fixed).batch(50)
    b = LiveEventGenerator(77, clock=lambda: fixed).batch(50)
    assert a == b


def test_disruption_profile_is_opt_in_and_injects_invalid_records():
    fixed = datetime(2026, 12, 1, 9, 0, tzinfo=timezone.utc)
    normal = LiveEventGenerator(8, clock=lambda: fixed).batch(200)
    disrupted = LiveEventGenerator(8, disruption_rate=1.0, clock=lambda: fixed).batch(200)
    assert all(
        event.get("server_ts") != "not-a-timestamp" and event.get("rating") != 9
        and event.get("amount_inr") != "NaN" and event.get("duration_sec", 1) > 0
        for _, _, event in normal
    )
    assert any(
        event.get("server_ts") == "not-a-timestamp"
        or event.get("rating") == 9
        or event.get("amount_inr") == "NaN"
        or event.get("duration_sec", 1) < 0
        for _, _, event in disrupted
    )


def test_jsonl_sink_writes_topic_key_and_synthetic_payload(tmp_path: Path):
    sink = JsonlSink(tmp_path)
    sink.send(TOPICS["player"], "SB-U000001", {"event_id": "E1", "synthetic": True})
    sink.close()
    line = (tmp_path / f"{TOPICS['player']}.jsonl").read_text().splitlines()[0]
    envelope = json.loads(line)
    assert envelope["topic"] == TOPICS["player"]
    assert envelope["key"] == "SB-U000001"
    assert envelope["value"]["synthetic"] is True


def test_disruption_cli_requires_positive_rate():
    args = build_parser().parse_args(["--profile", "disruption", "--dry-run", "--seconds", "1"])
    assert args.profile == "disruption"
    assert args.disruption_rate == 0.0
