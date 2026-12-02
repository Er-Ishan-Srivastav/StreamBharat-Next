#!/usr/bin/env python3
"""Continuous synthetic producer for StreamBharat's seven canonical Kafka feeds.

The producer is isolated from the accepted batch fixtures and the legacy Q17/Q18
private topics. All event payloads are explicitly marked synthetic.
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import random
import time
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable

LOG = logging.getLogger("streambharat.live_seven_feed")

TOPICS = {
    "player": "ott.player.events",
    "subscriptions": "ott.billing.subscr",
    "settlements": "ott.billing.settle",
    "search": "ott.app.search",
    "ratings": "ott.app.ratings",
    "ad_breaks": "ott.ads.breaks",
    "impressions": "ott.ads.impressions",
}
PARTITION_KEYS = {
    "player": "user_id", "subscriptions": "user_id", "settlements": "user_id",
    "search": "profile_id", "ratings": "profile_id", "ad_breaks": "user_id",
    "impressions": "user_id",
}
CONTENT = (
    ("SB-CNT-001", "Hindi"), ("SB-CNT-002", "English"),
    ("SB-CNT-003", "Tamil"), ("SB-CNT-004", "Telugu"),
    ("SB-CNT-005", "Bengali"), ("SB-CNT-006", "Malayalam"),
    ("SB-CNT-007", "Marathi"), ("SB-CNT-008", "Kannada"),
    ("SB-CNT-009", "Hindi"), ("SB-CNT-010", "English"),
)
USERS = tuple(f"SB-U{i:06d}" for i in range(1, 2501))


class LiveEventGenerator:
    """Seeded weighted event generator; optionally injects controlled anomalies."""

    def __init__(
        self, seed: int = 41, disruption_rate: float = 0.0,
        clock: Callable[[], datetime] | None = None,
    ):
        if not 0 <= disruption_rate <= 1:
            raise ValueError("disruption_rate must be between 0 and 1")
        self.rng = random.Random(seed)
        self.disruption_rate = disruption_rate
        self.clock = clock or (lambda: datetime.now(timezone.utc))
        self.sequence: Counter[str] = Counter()
        self.anomalies: Counter[str] = Counter()
        self.pending_impressions: list[dict[str, Any]] = []

    def _id(self, feed: str, prefix: str) -> str:
        self.sequence[feed] += 1
        return f"{prefix}-{self.sequence[feed]:012d}"

    def _identity(self):
        user = self.rng.choice(USERS)
        return user, f"{user}-P{self.rng.randint(1, 3)}", f"{user}-D{self.rng.randint(1, 4)}"

    def _timestamp(self, minutes_late: int = 0) -> str:
        return (self.clock() - timedelta(minutes=minutes_late)).isoformat(timespec="milliseconds")

    def _create(self, feed: str) -> dict[str, Any]:
        user, profile, device = self._identity()
        content, language = self.rng.choice(CONTENT)
        stamp = self._timestamp()
        if feed == "player":
            return {
                "event_id": self._id(feed, "SB-PLAY"), "user_id": user,
                "profile_id": profile, "device_id": device,
                "device_type": self.rng.choice(["android", "ios", "web", "smart_tv", "fire_tv"]),
                "content_id": content,
                "event_type": self.rng.choices(
                    ["start", "heartbeat", "pause", "seek", "resume", "stop", "complete"],
                    weights=[12, 54, 5, 4, 8, 9, 8],
                )[0],
                "position_sec": self.rng.randrange(0, 7200),
                "client_ts": stamp, "server_ts": stamp,
                "ip_city": self.rng.choice(["Mumbai", "Delhi", "Bengaluru", "Hyderabad", "Kolkata", "Pune"]),
                "app_version": self.rng.choice(["7.2.4", "7.3.0", "7.3.1"]),
                "synthetic": True, "schema_version": 1,
            }
        if feed == "subscriptions":
            return {
                "event_id": self._id(feed, "SB-SUB"), "user_id": user,
                "event_type": self.rng.choices(
                    ["subscribe", "renew", "payment_failed", "cancel", "upgrade"],
                    weights=[20, 40, 18, 8, 14],
                )[0],
                "plan": self.rng.choice(["mobile", "basic", "standard", "premium"]),
                "price": self.rng.choice(["99.00", "149.00", "199.00", "299.00", "499.00"]),
                "event_ts": stamp, "synthetic": True,
            }
        if feed == "settlements":
            failed = self.rng.random() < 0.06
            return {
                "gateway": self.rng.choice(["razorpay_sim", "payu_sim", "stripe_sim"]),
                "user_id": user, "charge_id": self._id(feed, "SB-CHARGE"),
                "settlement_id": None if failed else self._id(feed, "SB-SETTLE"),
                "amount_inr": self.rng.choice(["99.00", "149.00", "199.00", "299.00", "499.00"]),
                "settled_ts": stamp, "event_type": "payment_failed" if failed else "settled",
                "status": "failed" if failed else "success", "synthetic": True,
            }
        if feed == "search":
            return {
                "search_id": self._id(feed, "SB-SEARCH"), "profile_id": profile,
                "query_text": self.rng.choice(["crime thriller", "family drama", "new releases", "comedy", "documentary", "Tamil movies"]),
                "results_count": self.rng.randint(0, 30), "ts": stamp, "synthetic": True,
            }
        if feed == "ratings":
            return {
                "rating_id": self._id(feed, "SB-RATING"), "profile_id": profile,
                "content_id": content, "rating": self.rng.randint(1, 5),
                "ts": stamp, "synthetic": True,
            }
        if feed == "ad_breaks":
            break_id = self._id(feed, "SB-BREAK")
            filled = self.rng.random() < 0.91
            impression_id = f"{break_id}-IMP" if filled else None
            if filled:
                self.pending_impressions.append({
                    "impression_id": impression_id, "user_id": user,
                    "profile_id": profile, "content_id": content,
                    "campaign_id": self.rng.choice([f"SB-CAMP-{i:03d}" for i in range(1, 9)]),
                    "ad_break_ts": stamp, "duration_sec": self.rng.choice([10, 15, 20, 30]),
                    "completed": 1 if self.rng.random() < 0.87 else 0,
                    "cpm_inr": f"{self.rng.choice([35, 50, 75, 100, 125, 150]):.2f}",
                    "synthetic": True,
                })
            return {
                "break_id": break_id, "impression_id": impression_id,
                "user_id": user, "profile_id": profile, "content_id": content,
                "break_ts": stamp, "filled": 1 if filled else 0, "synthetic": True,
            }
        if self.pending_impressions:
            return self.pending_impressions.pop(0)
        return {
            "impression_id": self._id(feed, "SB-IMP"), "user_id": user,
            "profile_id": profile, "content_id": content,
            "campaign_id": self.rng.choice([f"SB-CAMP-{i:03d}" for i in range(1, 9)]),
            "ad_break_ts": stamp, "duration_sec": self.rng.choice([10, 15, 20, 30]),
            "completed": 1 if self.rng.random() < 0.87 else 0,
            "cpm_inr": f"{self.rng.choice([35, 50, 75, 100, 125, 150]):.2f}",
            "synthetic": True,
        }

    def batch(self, count: int) -> list[tuple[str, str | None, dict[str, Any]]]:
        if count < 0:
            raise ValueError("count cannot be negative")
        feeds = list(TOPICS)
        weights = [55, 8, 5, 10, 5, 7, 10]
        rows = []
        for _ in range(count):
            feed = self.rng.choices(feeds, weights=weights, k=1)[0]
            # Ad breaks may reserve a matching impression, which is emitted on
            # a later event tick so both independent Kafka topics are exercised.
            if feed == "impressions" and self.pending_impressions:
                event = self.pending_impressions.pop(0)
            else:
                event = self._create(feed)
            key = event.get(PARTITION_KEYS[feed])
            anomaly = None
            if self.disruption_rate and self.rng.random() < self.disruption_rate:
                anomaly = self.rng.choice(["duplicate", "late", "malformed"])
                if anomaly == "late":
                    ts_key = next((k for k in ("server_ts", "event_ts", "settled_ts", "ts", "break_ts", "ad_break_ts") if k in event), None)
                    if ts_key:
                        late = datetime.fromisoformat(event[ts_key]) - timedelta(minutes=self.rng.randint(3, 20))
                        event[ts_key] = late.isoformat(timespec="milliseconds")
                elif anomaly == "malformed":
                    if feed == "player": event["server_ts"] = "not-a-timestamp"
                    elif feed == "subscriptions": event.pop("event_ts", None)
                    elif feed == "settlements": event["amount_inr"] = "NaN"
                    elif feed == "ratings": event["rating"] = 9
                    elif feed == "impressions": event["duration_sec"] = -1
                    else: event["__malformed__"] = True
            rows.append((feed, key, event))
            if anomaly == "duplicate":
                # Publish the identical business event twice (same event_id and
                # key) so downstream deduplication is genuinely exercised. The
                # historical variant appended the copy but suppressed the
                # original, which emitted the event only once.
                rows.append((feed, key, dict(event)))
            if anomaly:
                self.anomalies[anomaly] += 1
        return rows


class JsonlSink:
    def __init__(self, root: Path):
        self.root = root
        self.root.mkdir(parents=True, exist_ok=True)
        self.handles = {}

    def send(self, topic: str, key: str | None, event: dict[str, Any]):
        handle = self.handles.get(topic)
        if handle is None:
            handle = self.handles[topic] = (self.root / f"{topic}.jsonl").open("a", encoding="utf-8")
        handle.write(json.dumps({"topic": topic, "key": key, "value": event}, separators=(",", ":")) + "\n")
        handle.flush()

    def flush(self):
        return 0

    def close(self):
        for handle in self.handles.values(): handle.close()
        return 0


class KafkaSink:
    def __init__(self, bootstrap_servers: str):
        try:
            from confluent_kafka import Producer
        except ImportError as exc:
            raise RuntimeError("Install the Kafka extra: pip install -e '.[kafka]' ") from exc
        self.errors = 0
        self.producer = Producer({
            "bootstrap.servers": bootstrap_servers, "client.id": "streambharat-live-seven-feed",
            "enable.idempotence": True, "acks": "all", "compression.type": "lz4", "linger.ms": 10,
        })

    def send(self, topic: str, key: str | None, event: dict[str, Any]):
        def delivered(error, _message):
            if error is not None:
                self.errors += 1
                LOG.error("Kafka delivery failed: %s", error)
        payload = json.dumps(event, separators=(",", ":"), ensure_ascii=False).encode()
        while True:
            try:
                self.producer.produce(topic, key=None if key is None else str(key).encode(), value=payload, on_delivery=delivered)
                break
            except BufferError:
                self.producer.poll(0.5)
        self.producer.poll(0)

    def flush(self):
        return self.producer.flush(10)

    def close(self):
        return self.producer.flush(30) + self.errors


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", choices=["normal", "high-load", "disruption"], default="normal")
    parser.add_argument("--events-per-second", type=int, default=25)
    parser.add_argument("--seconds", type=int, default=0, help="0 runs until Ctrl+C")
    parser.add_argument("--seed", type=int, default=41)
    parser.add_argument("--disruption-rate", type=float, default=0.0)
    parser.add_argument("--bootstrap-servers", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    parser.add_argument("--dry-run", action="store_true", help="write Kafka-envelope JSONL locally instead of publishing")
    parser.add_argument("--output-dir", default="logs/live_source_demo")
    return parser


def run(args: argparse.Namespace) -> dict[str, Any]:
    if args.events_per_second < 1 or args.seconds < 0:
        raise ValueError("events-per-second must be positive and seconds cannot be negative")
    if args.profile == "disruption" and args.disruption_rate <= 0:
        raise ValueError("disruption profile requires --disruption-rate > 0")
    if not 0 <= args.disruption_rate <= 1:
        raise ValueError("disruption-rate must be between 0 and 1")
    rate = args.events_per_second
    generator = LiveEventGenerator(args.seed, args.disruption_rate if args.profile == "disruption" else 0.0)
    sink = JsonlSink(Path(args.output_dir)) if args.dry_run else KafkaSink(args.bootstrap_servers)
    counts: Counter[str] = Counter()
    started = time.monotonic()
    stop_at = None if args.seconds == 0 else started + args.seconds
    sequence = 0
    try:
        while stop_at is None or time.monotonic() < stop_at:
            tick = time.monotonic()
            # High-load uses the configured target directly; normal mode also honors it.
            batch = generator.batch(rate)
            for feed, key, event in batch:
                sink.send(TOPICS[feed], key, event)
                counts[feed] += 1
                sequence += 1
            sink.flush()
            if stop_at is not None and time.monotonic() >= stop_at:
                break
            delay = max(0.0, 1.0 - (time.monotonic() - tick))
            time.sleep(delay)
    except KeyboardInterrupt:
        LOG.info("Interrupted; flushing producer")
    finally:
        failures = sink.close()
    return {
        "status": "completed" if not failures else "delivery_errors",
        "synthetic": True, "profile": args.profile, "seed": args.seed,
        "configured_events_per_second": rate, "published_events": sequence,
        "by_feed": dict(counts), "duration_seconds": round(time.monotonic() - started, 3),
        "delivery_errors": failures,
        "anomalies": dict(generator.anomalies),
        "disruption_rate": args.disruption_rate if args.profile == "disruption" else 0.0,
    }


def main() -> None:
    parser = build_parser()
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    try:
        result = run(args)
    except Exception as exc:
        LOG.error("Live producer failed: %s", exc)
        raise SystemExit(1) from exc
    print(json.dumps(result, indent=2))
    if result["delivery_errors"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
