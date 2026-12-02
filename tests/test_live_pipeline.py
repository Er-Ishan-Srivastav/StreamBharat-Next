"""JVM-free unit tests for the unified 21-query live pipeline internals."""
from __future__ import annotations

import json
import signal
import threading

import pytest

from streambharat.live_pipeline import (
    EXPECTED_QUERY_COUNT,
    STARTERS,
    BaselineBuilder,
    PipelineConfig,
    PipelineContext,
    PipelineStatusWriter,
    QueryRegistry,
    QuerySpec,
    build_query_plan,
    install_signal_handlers,
    resolve_catalog_path,
)


def _plan_names() -> list[str]:
    return [spec.name for spec in build_query_plan()]


def test_query_plan_has_21_unique_grouped_queries():
    plan = build_query_plan()
    assert len(plan) == EXPECTED_QUERY_COUNT == 21
    names = [spec.name for spec in plan]
    assert len(set(names)) == 21
    families = {}
    for spec in plan:
        families[spec.family] = families.get(spec.family, 0) + 1
    assert families == {
        "bronze": 7,
        "dlq": 7,
        "sessions": 1,
        "ad_matching": 2,
        "q17": 2,
        "q18": 2,
    }
    groups = [spec.group for spec in plan]
    assert groups == sorted(groups), "plan must start in non-decreasing family groups"


def test_query_names_keep_committed_conventions():
    names = set(_plan_names())
    assert "streambharat_session_windows" in names
    assert "streambharat_ad_break_impression_join" in names
    assert "streambharat_orphan_impressions" in names
    assert "streambharat_kafka_q17_trending" in names
    assert "streambharat_live_dlq_plays" in names
    assert "streambharat_kafka_q18_ad_pacing" in names
    assert "streambharat_live_dlq_ads" in names
    for alias in (
        "player_events", "billing_subscr", "billing_settle", "app_search",
        "app_ratings", "ads_breaks", "ads_impressions",
    ):
        assert f"streambharat_bronze_{alias}" in names
        assert f"streambharat_dlq_{alias}" in names


def test_every_plan_key_has_a_starter():
    plan = build_query_plan()
    assert set(STARTERS) == {spec.key for spec in plan}
    assert callable(STARTERS["bronze:player_events"])


class _FakeProgress:
    def __init__(self, batch_id: int):
        self.batchId = batch_id


class _FakeQuery:
    def __init__(self, active: bool = True, batch_id: int | None = None):
        self.isActive = active
        self.lastProgress = _FakeProgress(batch_id) if batch_id is not None else None


def _registry() -> QueryRegistry:
    return QueryRegistry(build_query_plan())


def test_registry_health_requires_started_active_and_observed_progress():
    registry = _registry()
    name = "streambharat_bronze_player_events"
    query = _FakeQuery(active=True, batch_id=3)
    queries = {name: query}
    registry.mark_started(name)

    registry.refresh(queries, stop_requested=False)
    state = registry.snapshot()[name]
    assert state["active"] is True
    assert state["last_batch_id"] == 3
    assert state["healthy"] is False  # no progress observed yet, only one poll

    registry.refresh(queries, stop_requested=False)
    assert registry.snapshot()[name]["healthy"] is True  # idle-poll threshold reached

    registry.mark_progress(name)
    assert registry.snapshot()[name]["first_progress_at"] is not None


def test_registry_marks_unexpected_termination_but_not_planned_stop():
    registry = _registry()
    name = "streambharat_session_windows"
    registry.mark_started(name)
    registry.refresh({name: _FakeQuery(active=False)}, stop_requested=False)
    assert registry.snapshot()[name]["error"] == "query no longer active"
    assert registry.counts()["failed"] == 1

    registry2 = _registry()
    registry2.mark_started(name)
    registry2.refresh({name: _FakeQuery(active=False)}, stop_requested=True)
    assert registry2.snapshot()[name]["error"] is None


def test_registry_mark_stopped_is_truthful_and_preserves_errors():
    registry = _registry()
    name = _plan_names()[0]
    registry.mark_started(name)
    registry.refresh({name: _FakeQuery(active=True)}, stop_requested=False)
    registry.refresh({name: _FakeQuery(active=True)}, stop_requested=False)
    assert registry.counts()["healthy"] == 1
    registry.mark_failed(name, "boom")
    registry.mark_stopped()
    snapshot = registry.snapshot()
    assert snapshot[name]["active"] is False
    assert snapshot[name]["healthy"] is False
    assert snapshot[name]["error"] == "boom"
    counts = registry.counts()
    assert counts["active"] == 0 and counts["healthy"] == 0 and counts["total"] == 21


def test_pipeline_config_derives_run_scoped_paths(tmp_path):
    cfg = PipelineConfig(delta_root=str(tmp_path / "run"), bootstrap_servers="kafka:29092")
    assert cfg.checkpoint_root == str(tmp_path / "run" / "_checkpoints")
    assert cfg.bronze_player_path.endswith("bronze/player_events")
    assert cfg.sessions_output.endswith("silver/viewing_sessions_stream")
    assert cfg.trending_output.endswith("gold/trending")
    assert cfg.metrics_output.endswith("gold/stream_metrics")
    manifest = cfg.paths_manifest()
    assert manifest["status_file"] == cfg.status_file
    assert "q18_ledger" in manifest and "trending_baseline" in manifest
    with pytest.raises(ValueError):
        PipelineConfig(delta_root="")


def test_resolve_catalog_path_uses_configured_or_empty_fallback(tmp_path):
    cfg = PipelineConfig(delta_root=str(tmp_path / "run"))
    resolved = resolve_catalog_path(cfg)
    assert resolved.endswith(".json")
    with open(resolved, encoding="utf-8") as handle:
        assert json.load(handle) == []

    real = tmp_path / "catalog_2026-12-02.json"
    real.write_text("[]", encoding="utf-8")
    cfg2 = PipelineConfig(delta_root=str(tmp_path / "run2"), catalog_path=str(real))
    assert resolve_catalog_path(cfg2) == str(real)


def test_status_writer_publishes_atomic_truthful_json(tmp_path):
    cfg = PipelineConfig(delta_root=str(tmp_path))
    registry = _registry()
    writer = PipelineStatusWriter(cfg.status_file, base={"run_id": "unit-test"})
    writer.set_phase("running")
    writer.publish(registry=registry, listener=None, stop_requested=False)
    with open(cfg.status_file, encoding="utf-8") as handle:
        payload = json.load(handle)
    assert payload["run_id"] == "unit-test"
    assert payload["phase"] == "running"
    assert payload["counts"]["total"] == 21
    assert len(payload["queries"]) == 21
    writer.set_phase("stopped")
    writer.set_extra("baseline", {"status": "built"})
    writer.publish(registry=registry, stop_requested=True)
    with open(cfg.status_file, encoding="utf-8") as handle:
        payload = json.load(handle)
    assert payload["phase"] == "stopped"
    assert payload["baseline"] == {"status": "built"}
    assert payload["stop_requested"] is True


def test_signal_handling_is_idempotent():
    event = threading.Event()
    original_term = signal.getsignal(signal.SIGTERM)
    original_int = signal.getsignal(signal.SIGINT)
    try:
        install_signal_handlers(event)
        handler = signal.getsignal(signal.SIGTERM)
        handler(signal.SIGTERM, None)
        assert event.is_set()
        # A repeated signal must be a no-op, never a second KeyboardInterrupt.
        handler(signal.SIGTERM, None)
        handler(signal.SIGINT, None)
        assert event.is_set()
    finally:
        signal.signal(signal.SIGTERM, original_term)
        signal.signal(signal.SIGINT, original_int)


def test_baseline_builder_skips_when_catalog_unconfigured(tmp_path):
    cfg = PipelineConfig(delta_root=str(tmp_path), wait_baseline_seconds=0.0)
    cfg.resolved_catalog = None
    status = PipelineStatusWriter(str(tmp_path / "status.json"), base={})
    registry = _registry()
    ctx = PipelineContext(spark=object(), cfg=cfg, registry=registry, status=status)
    stop_event = threading.Event()
    builder = BaselineBuilder(ctx, stop_event, poll_seconds=0.05)
    # A dummy spark without Delta support must not crash the builder; it must
    # record a truthful skipped/failed state instead.
    builder.run()
    assert status.build()["baseline"]["status"] in {"skipped", "failed", "stopped"}