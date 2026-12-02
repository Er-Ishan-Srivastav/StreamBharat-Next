# StreamBharat-Next — implementation ledger and acceptance status
**Status date:** 2 December 2026  
**Repository:** Er-Ishan-Srivastav/StreamBharat-Next  
**Working branch:** implementation/evaluator-ready-platform  
**Purpose:** handoff-grade record of the architecture, completed work, verified evidence, local-only changes, failed acceptance attempts, and remaining implementation gates.

> **Current delivery state:** the synthetic batch + BI path has a recorded passing acceptance. The continuous live-streaming path is implemented and has successfully started its producer/chaos scenario, but Phase 2 is **not accepted**: the resumed pipeline did not register all 21 streaming queries healthy within the 90-second startup gate. Do not present live streaming, full Workbook Q1–Q20, performance, or production readiness as complete.
>
> **2 December continuation-session update (Arena branch `arena/6664dc2f-streambharat-next`):** the Phase 2 runtime described in Section 3F existed only in the user's local Windows worktree and was never committed or pushed. This session reconciled Git state (see Section 7), re-implemented and committed the consolidated Phase 2 stabilization as source-controlled code on the Arena branch (unified 21-query `live_pipeline.py`, rewritten non-blocking metrics writer, Phase 2 launcher/gate/verifier tooling, acceptance Compose overlay, producer duplicate-injection fix), and validated it with 42 focused unit tests, full-suite collection (115 passed; the 22 remaining failures are JVM-absent sandbox errors, not regressions), `bash -n`, `py_compile` and Compose YAML validation. **No live acceptance run has been executed in this environment** (no Docker/Spark/Kafka here); Phase 2 acceptance still requires the documented host run, and its pass criteria are unchanged.

## 1. How to read this ledger

- **Accepted:** a recorded end-to-end acceptance run passed its stated criteria.
- **Verified component:** a component or bounded test ran successfully, but the complete system path remains unaccepted.
- **Attempted / failed gate:** execution reached the feature but failed one or more acceptance conditions.
- **Pending:** implementation or runtime evidence is not yet available.
- Synthetic data is scenario data. It is not real customer activity and is not a substitute for the original course archive.

## 2. Product scope and architecture

StreamBharat-Next is an OTT analytics and data-engineering platform, not a consumer video player. It converts heterogeneous playback, subscription, settlement, search, rating, advertising, catalogue and CDN data into analytical products for product, content, finance, advertising and operations teams.

There are two distinct execution tracks. They share data-engineering principles and may share explicitly defined serving contracts, but one does not prove acceptance of the other.

### Track A — original Workbook / file-based analytics

- Inputs: original course archive (player, billing, catalogue, advertising, search/profile and CDN source files).
- Finite PySpark execution: Q1–Q16, Q19 and Q20, in documented dependency order.
- Q17 and Q18 in the original workbook use a file-source simulator and Structured Streaming; they are started and accepted separately from the finite batch path.
- Delta Lake holds raw/cleaned/business outputs. Spark MLlib supports recommendation and churn use cases.
- **Boundary:** the original course archive is external to Git and has not been run end-to-end in this current acceptance sequence. Do not claim Workbook Q1–Q20 acceptance.

### Track B — Hybrid Data Lab / Kafka extension

- Deterministic synthetic source generation with manifest/checksums and preflight; optional public catalogue enrichment (Wikidata) and optional Wikimedia pageview sidecar. Pageviews are not OTT playback or watch-time events.
- Seven canonical Kafka feeds:
  - ott.player.events
  - ott.billing.subscr
  - ott.billing.settle
  - ott.app.search
  - ott.app.ratings
  - ott.ads.breaks
  - ott.ads.impressions
- Additional live/reference/output topics include ott.live.plays, ott.live.ads, ott.dlq, ott.metrics.trending, ott.alerts.ad_pacing and ott.ref.subscription_state.
- Processing flow:
  1. Source factory writes reproducible synthetic files and a manifest.
  2. Producer/replay publishes the seven canonical feeds to Kafka.
  3. Spark ingests append-only Bronze Delta records with Kafka topic, partition, offset, key/timestamps and ingestion lineage.
  4. Validation routes invalid records to reason-coded Delta/DLQ output; source offsets and Bronze rows are reconciled.
  5. Silver performs typing, timestamp/device-clock correction, deduplication, subscription SCD2, search/CDN normalization and ad-break/impression matching.
  6. Gold produces business-grain facts and aggregates: watch time, sessions, engagement, active users, content rankings, ad delivery/campaigns, finance/royalties, CDN, quality and live metrics.
  7. Spark publishes query-ready results into PostgreSQL staging/serving tables.
  8. Metabase reads the PostgreSQL serving boundary; it should not query raw streaming state directly.

### Live streaming extension

The live pipeline is intended to run 21 Structured Streaming queries across Bronze ingestion, DLQ handling and live business outputs. The recorded query families include seven Bronze feed consumers, per-feed DLQ consumers, live viewing sessions (Q9), ad matching (Q10), orphan-impression handling, live playback DLQ, historical-baseline trending (Q17), ad DLQ and ad pacing (Q18). The seven-feed synthetic producer can run at a configured event rate and has controlled duplicate/late/malformed disruption profiles.

A streaming metrics listener collects query progress, derives Kafka topic/partition lag using broker watermarks, queues metric rows and writes them to a Delta metrics table from a separate writer thread. Continuous PostgreSQL serving reads live Delta products. Metabase's operational panels depend on populated/fresh metrics and serving outputs; those are not yet accepted as an end-to-end live experience.

### Local technology and topology

- Python 3.10; Apache Kafka 3.8 (KRaft); Apache Spark 3.5.3; Delta Lake 3.2.1; PostgreSQL 16; Metabase 0.64.1.
- Docker Compose services: Kafka, Kafka UI, Spark master, Spark worker, workspace, PostgreSQL warehouse, Metabase, and Metabase metadata PostgreSQL.
- Observed Spark capacity: one registered worker, 2 cores and 2 GiB advertised memory. Docker worker HostConfig memory/CPU limits were unset in the captured inspect output. Do not infer spare capacity from post-run docker stats.
- Main local Compose file: docker-compose.rebuild.yml. The current acceptance environment adds docker-compose.acceptance.yml, Compose project sbnext-accept-20261202, and its dedicated acceptance network/volumes. Do not mix this profile with legacy docker-compose.kafka.yml helper commands or the older project names.
- Local endpoints: Kafka UI 8080; Metabase 3000; Spark master UI 8082; Spark worker UI 8083; workspace Spark app UI 4040; Jupyter 8888; PostgreSQL host port 5433.

## 3. Categorized implementation inventory

### A. Repository, runtime and operational foundations

**Verified / in place**
- implementation/evaluator-ready-platform is the active branch in the user's local Git Bash session.
- Dedicated acceptance Compose project, network and persistent volumes isolate the current acceptance stack.
- Docker services were observed healthy/running; Kafka, PostgreSQL, Spark master/worker and workspace were accessible.
- The workspace uses the Spark 3.5.3 image and Python 3.10 runtime.
- The launcher now treats Git SHA/worktree metadata as optional inside the container, because Git is not installed in the workspace.
- CRLF handling was corrected for scripts/run_phase2_acceptance.sh; bash -n passed after normalization.

**Operational constraints**
- Never use docker compose down -v, docker volume prune, docker system prune --volumes, destructive git reset --hard, or git clean -fd as a troubleshooting shortcut.
- Preserve Phase 1 Delta roots, all acceptance logs, Kafka offsets and PostgreSQL/Metabase volumes.
- Keep raw/generated datasets, Delta files, checkpoints, runtime logs and secrets out of Git.

### B. Source generation and replay

**Verified / in place**
- Deterministic hybrid source preparation, manifests, checksums and preflight.
- Seven-feed producer supports normal and disruption profiles, rate, seed, duration, active users and report/status files.
- Phase 2 producer successfully published disruption-profile events with zero delivery errors in multiple attempts (run evidence below).

**Pending**
- A longer sustained normal-load soak with complete stream/serving/metrics reconciliation.
- Measured throughput and latency benchmarks at larger input sizes.

### C. Kafka, Bronze and DLQ

**Accepted in the earlier 34,087-event integration run**
- Seven canonical feeds ingested.
- 22/22 Kafka partitions reconciled to Bronze, with zero count delta.
- Source-to-Bronze accounting passed.

**Accepted again for the smaller 2 December isolated Phase 1 batch**
- 1,067 input events reconciled to Bronze.
- 22/22 Kafka partitions reconciled.

**Important nuance**
- The 34,087-event integration input contained no invalid rows, so it did not establish a populated DLQ for that run.
- A separate compact demo previously exercised two invalid records (including INVALID_RATING and MISSING_POSITION); that evidence is separate and must not be merged into the 34,087 total.

### D. Delta Lake, Silver and Gold analytics

**Verified / in place**
- Bronze/Silver/Gold architecture and data contracts.
- Player-event cleaning, deduplication/device-clock handling, subscription SCD2, engagement/session outputs, ad matching/delivery, financial reconciliation/royalties and CDN analytics are part of the existing batch implementation.
- The 34,087-event baseline passed 14 required Delta output contracts.
- The 2 December Phase 1 acceptance recorded 13 Delta outputs for its isolated, smaller source set.
- Phase 1 Delta/checkpoint roots are isolated from the original shared lake paths.

**Pending**
- Live Delta outputs and all streaming query checkpoints must be validated across a successful resume.
- Original Workbook output schemas/counts/business rules still need the actual course archive.

### E. PostgreSQL serving and Metabase

**Accepted**
- Earlier 34,087-event run populated 12 PostgreSQL serving tables.
- 2 December isolated Phase 1 run populated 12 PostgreSQL serving tables.
- 23 saved SQL questions passed the Phase 1 PostgreSQL smoke verification.
- Metabase verifier passed for 3 dashboards and 23 questions; 392 PostgreSQL field IDs were resolved and chart visualizations/layouts were applied.
- Dashboard names recorded: Executive OTT Performance; Streaming & Delivery Operations; Finance & Data Quality.

**Pending**
- The original baseline documentation described 20 committed SQL questions; the 2 December Phase 1 verification used 23. Preserve this distinction rather than retroactively changing the earlier evidence.
- Visual polish, interactive dashboard filters, cross-filtering/drill-through and live operations panels still need browser/UI acceptance with screenshots.
- No authentic external published-metrics comparison was completed: Phase 1 published_metrics.csv was intentionally header-only.

### F. Monitoring and live pipeline lifecycle

**Verified components**
- The unified live pipeline and continuous serving processes can start in the local Compose environment.
- Producer reports have shown completed disruption runs and zero broker delivery errors.
- Shutdown code and listener lifecycle have been iterated.
- Latest local syntax/compile checks passed after the metrics patch.

**Local changes applied but not yet runtime-accepted (user worktree, 2 December session)**
- scripts/run_phase2_acceptance.sh: optional Git metadata; shutdown-in-progress guard in the acceptance failure handler.
- scripts/start_live_demo.sh: PostgreSQL serving Spark process is configured to use local[1], leaving the shared Spark worker for the 21-query live pipeline.
- src/streambharat/live_pipeline.py and src/streambharat/serve_postgres.py: termination handlers were made idempotent so a repeated signal does not intentionally raise another KeyboardInterrupt during cleanup.
- scripts/stop_live_demo.sh: configurable stop timeout (default 300 seconds) and timeout-aware warning text.
- src/streambharat/monitoring.py: metrics writer batches queued metric rows (default maximum 5,000 rows), applies a bounded queue drain (default 90 seconds), and uses a bounded writer-thread join (default 15 seconds). These changes were syntax/compile checked but not yet proven by a successful Phase 2 acceptance run.
- The metrics queue had previously become full and logged dropped metric batches. The latest batching patch is intended to reduce Delta write amplification; its effect remains to be measured.

**Committed re-implementation (Arena branch, 2 December continuation session)**
The items above were verified to be absent from the remote branch. The following committed code supersedes or consolidates them on `arena/6664dc2f-streambharat-next` (base `85e0ebf` = remote tip of `implementation/evaluator-ready-platform`):
- src/streambharat/monitoring.py — rewritten: the committed file had a duplicated `close()` and performed blocking Kafka watermark lookups (up to 22 × 3 s) plus a synchronous Delta commit on the listener callback thread. The rewrite moves lag resolution and Delta writes to a bounded daemon writer thread with row coalescing (default 5,000 rows / 10 s flush), a TTL-cached watermark lookup, bounded idempotent close (30 s callback wait / 90 s drain / 15 s join, all env-tunable), dropped-event counters and a truthful `status()` for the status file. Public API (`METRIC_SCHEMA`, `parse_end_offsets`, `attach/detach_streaming_metrics`, listener callback fields) is unchanged, so all existing callers and `tests/test_monitoring.py` still pass.
- src/streambharat/live_pipeline.py — new unified 21-query orchestrator (7 Bronze + 7 DLQ + Q9 sessions + Q10 matched + orphan + Q17 + live-player DLQ + Q18 + live-ad DLQ) in one SparkSession: staggered family-group startup, explicit `processingTime` triggers on every query (the standalone Q9/Q10 jobs previously ran back-to-back), truthful atomic JSON status file with per-query registered/started/healthy/active/error state, idempotent SIGTERM/SIGINT handling, deterministic bounded shutdown (drain → stop once → await actual termination → detach metrics → single `spark.stop()`), and an async bounded Q17 baseline builder that degrades to an explicitly-empty baseline frame instead of blocking. `--print-plan` emits the 21-query plan without a Spark session. Q18 consumes the canonical `ott.ads.impressions` feed (payload is a superset of the committed AD_SCHEMA); Q17 derives play rows from `ott.player.events` (event_ts = client_ts else server_ts, catalogue language enrichment) with the committed live-DLQ reason-code contract. The legacy `ott.live.plays`/`ott.live.ads` topics remain the workbook-demo interface.
- src/streambharat/kafka_streams.py — `kafka_json_stream` gained an additive `start_dlq` flag (default preserves behavior) so the orchestrator starts/registers/gates every query explicitly.
- src/streambharat/ad_matching_stream.py — mechanical refactor: Q10 matched/orphan frame construction extracted to `build_matched_delivery`/`build_orphan_impressions`; `run_ad_matching_stream` behavior is unchanged.
- src/streambharat/spark_session.py — additive `SPARK_EXECUTOR_CORES`/`SPARK_CORES_MAX` env knobs (unset by default). With the historical 1-core-executor default, the master requests two 1-core executors and only one fits the worker's advertised 2,048 MiB, silently halving parallelism; `SPARK_EXECUTOR_CORES=2` yields exactly one 2-core executor (1500 m + 384 m overhead) that fits.
- src/streambharat/serve_postgres.py — additive `--delta-root`/`SERVING_DELTA_ROOT` run-scoped path resolution (unset = historical shared-lake behavior), interruptible `--continuous --interval-seconds` mode reusing one Spark session per process, and idempotent signal handlers. Airflow DAG and `--date` one-shot behavior unchanged.
- scripts/run_phase2_acceptance.sh — new deterministic host-side launcher: preflight (8 services, Kafka topics, ALIVE worker + capacity evidence, source refs), continuous serving on `local[1]`, cluster pipeline with executor sizing, status-file startup gate (90 s initial / 150 s resume budget incl. checkpoint recovery — not a blind timeout increase), chaos producer, producer-first bounded drain, guarded single-invocation stops, snapshot → resume → gate → burst → snapshot, best-effort PySpark reconciliation, final serving pass, verifier, acceptance report; ERR trap preserves evidence and never double-stops.
- scripts/phase2_tools.py — new JVM-free gate/status/snapshot/producer-check/reconcile helpers (gate never infers readiness from driver liveness).
- scripts/verify_phase2_acceptance.py — new acceptance verifier: producer reports (zero delivery errors), live gate evidence, truthful final status (phase stopped, zero failed queries, zero active), required Bronze/DLQ/metrics Delta outputs + live business outputs, metrics-writer health, resume continuity (advancing commits, complete checkpoint set, burst report), PostgreSQL freshness (injected-connector-testable), reconciliation and disruption-injection checks; exits 0 only with zero failures.
- docker-compose.acceptance.yml — new acceptance overlay: dedicated network name, bounded worker ceiling, workspace executor-sizing defaults. Applying it recreates containers (network rename) but preserves all named volumes.
- producers/live_seven_feed.py — fixed the duplicate disruption profile: it previously appended a copy but suppressed the original, emitting the event only once; it now publishes the identical event twice (same event_id/key) and reports `anomalies` + `disruption_rate` in the producer report for reconciliation. Normal-profile output and seed determinism are unchanged.
- scripts/stop_live_demo.sh — configurable `STOP_TIMEOUT` (default 300 s) with truthful timeout reporting.
- Repository hygiene: removed the accidental tracked file `ts -maxdepth 3 -type f` (a captured `less` help screen, 17 KB, not evidence or data).

## 4. Acceptance and execution evidence

Do not merge these runs into one synthetic count. Each has its own source profile, state and acceptance boundary.

### 4.1 Earlier integration baseline — 34,087 events

- Source location: data/hybrid/integration.
- Seven feeds; 34,087 source records.
- 22/22 Kafka partitions reconciled.
- 14 required Delta output contracts passed.
- 12 PostgreSQL serving tables populated.
- Three dashboards and 20 saved SQL questions existed; the earlier BI verification recorded 20 questions executed.
- The source contained zero invalid records. Its DLQ output should not be described as populated by this run.

### 4.2 Phase 1 isolated batch + BI acceptance — accepted 2 December

- Run ID: acceptance-20261202-retry2.
- Source: data/hybrid/acceptance-20261202/source.
- Source configuration: two business days, 50 users, 50 catalogue titles, seed 42; 1,067 source events. The generated source manifest is authoritative for exact date bounds.
- Delta root: lake/acceptance-20261202-retry2.
- Checkpoint root: lake/acceptance-20261202-retry2/_checkpoints.
- Logs/report: logs/hybrid_runs/acceptance-20261202-retry2/; report run-summary.json.
- Result: 1,067/1,067 source events accounted in Bronze; 22/22 partitions reconciled; 13 Delta outputs; 12 PostgreSQL serving tables; 23/23 SQL questions passed; 3 Metabase dashboards passed verification; 392 field IDs resolved.
- Phase 1 finalizer reported: phase1_batch_and_bi_accepted.
- Scope limit: synthetic data only; published metrics reference was empty/header-only, so board-metric reconciliation was not proven.

### 4.3 Phase 2 live acceptance — attempted, not accepted

**Attempt A — 30 events/s chaos**
- Chaos report: 989 published events in ~30 seconds, zero delivery errors.
- Anomalies: 89 duplicate, 103 late, 97 malformed.
- Pipeline shutdown exceeded the original 90-second wait. Subsequent stop completed; acceptance failed.

**Attempt B — 8 events/s chaos**
- Chaos report: 266 events in ~30 seconds, zero delivery errors.
- Anomalies: 26 duplicate, 23 late, 27 malformed.
- Pipeline shutdown exceeded 90 seconds; a subsequent stop completed; acceptance failed.

**Attempt C — 5 events/s chaos / resume exercise**
- Chaos report: 164 events in ~30 seconds, zero delivery errors.
- Anomalies: 14 duplicate, 17 late, 18 malformed.
- Initial producer, pipeline and serving all started; first stop completed cleanly.
- Resume then failed the startup gate: all 21 queries did not register healthy within 90 seconds.

**Latest recorded run — 2 December Phase 2.5**
- Run ID: 20261202T083639Z-69444.
- Live Delta root: lake/live_demo/phase2-20261202T083639Z-69372.
- Log root: logs/phase2_acceptance/20261202T083639Z-69372/20261202T083639Z-69444.
- Chaos profile: 5 events/s for 30 seconds, 30% disruption; 164 events; 14 duplicates, 17 late and 18 malformed; zero delivery errors.
- Initial stop after the chaos run reported producer, pipeline and serving stopped cleanly.
- Resume step then logged: Pipeline did not register all 21 healthy streaming queries within 90 seconds. The final acceptance trap preserved the run's logs/state and marked the run failed.
- The resumed pipeline log shows query starts and micro-batches falling behind the 10-second trigger (recorded trigger executions ranging roughly 13–52 seconds). This is not a passed live acceptance.
- Latest inspected worker: one ALIVE worker, 2 cores, 2,048 MiB advertised memory. Spark application resource allocation and query startup/throughput remain to be corrected.

### 4.4 Test and validation status

- Earlier repository baseline recorded 95 passing tests and passing CI runs (see the existing 1 December baseline/change history).
- A focused local regression run of 27 tests passed before the current metrics-writer patch.
- After the latest local patch: bash -n checks for shell scripts and python3 -m py_compile for monitoring/live/serving modules passed.
- **Not yet run/passed:** full pytest suite after the latest patch; live end-to-end Phase 2 acceptance; complete course-data Q1–Q20; benchmark suite; resilience suite.

### 4.5 Arena continuation-session verification (2 December, code-level only)

Environment: Linux sandbox, Python 3.11, pytest 9.2, pyspark 3.5.3 + delta-spark 3.2.1 importable, **no Docker, no Java, no Kafka, no lake/logs data**. No live system run was possible or attempted here; nothing in this section is runtime acceptance evidence.

- Focused regression: `python3 -m pytest tests/test_monitoring.py tests/test_monitoring_writer.py tests/test_live_pipeline.py tests/test_phase2_acceptance_tools.py tests/test_live_seven_feed.py -q` → **42 passed**.
- Full suite: **137 collected, 115 passed, 22 failed/errored — every one a `PySparkRuntimeError: JAVA_HOME is not set`** (sandbox has no JVM). Zero collection/import errors, so all committed modules (including the rewritten monitoring, refactored ad-matching and new live_pipeline) import cleanly.
- `python3 -m py_compile` passed for every changed/new Python file; `bash -n` passed for `scripts/run_phase2_acceptance.sh` and `scripts/stop_live_demo.sh`; all four Compose YAML files parse.
- `python3 -m streambharat.live_pipeline --print-plan` emits exactly 21 uniquely named queries in grouped family order without a Spark session.
- New JVM-free unit coverage: 21-query plan invariants, registry health/termination/mark-stopped semantics, status-file atomicity, signal-handler idempotency, catalog fallback, metrics writer batching/drop-counting/idempotent close, gate evaluation, Delta commit counting, producer/verifier evaluation (including injected-connector PostgreSQL checks) and producer duplicate-injection accounting.
- CI note: `tests.yml` triggers on push to `main`/feature branches and PRs to `main` only. The Arena branch push will not itself run CI; the JVM suite must be proven in CI (PR to main) or in the workspace container before Phase 2 acceptance is claimed.

## 5. Next implementation phases — ordered

### P0 — close Phase 2 runtime acceptance

**Committed implementation is in place (Section 3F); what remains is the host-side runtime evidence.** All Python validation runs **inside the workspace container** (the host Python has no pytest/pyspark; the container image installs the package plus the kafka/postgres/test extras).

```bash
# 0) Sync the local worktree FIRST (preserve everything; see Section 7.1 for
#    the observed conflicted-README state on the host):
cd ~/StreamBharat-Next
git status                                   # inspect any in-progress merge/rebase
git merge --abort 2>/dev/null || git rebase --abort 2>/dev/null || true
mkdir -p ../sbnext-local-backup-20261202
cp scripts/run_phase2_acceptance.sh docker-compose.acceptance.yml \
   src/streambharat/live_pipeline.py ../sbnext-local-backup-20261202/ 2>/dev/null || true
git stash push -u -m "local phase2 variants 2026-12-02"
git fetch origin
git pull --ff-only origin implementation/evaluator-ready-platform

# 1) Build the stack image from the committed Dockerfile.spark and recreate
#    containers (fixes "Missing workspace dependencies" from a stale image;
#    named volumes — Kafka/PostgreSQL/Metabase data — are preserved).
docker compose -p sbnext-accept-20261202 \
  -f docker-compose.rebuild.yml -f docker-compose.acceptance.yml build
docker compose -p sbnext-accept-20261202 \
  -f docker-compose.rebuild.yml -f docker-compose.acceptance.yml up -d --force-recreate

# 2) Static validation inside the workspace container.
docker compose -p sbnext-accept-20261202 -f docker-compose.rebuild.yml \
  -f docker-compose.acceptance.yml exec -T workspace python3 -c \
  'import pyspark, delta, confluent_kafka, psycopg2; print("DEPS OK")'
docker compose -p sbnext-accept-20261202 -f docker-compose.rebuild.yml \
  -f docker-compose.acceptance.yml exec -T workspace bash -lc 'python3 -m pytest \
    tests/test_monitoring.py tests/test_monitoring_writer.py tests/test_live_pipeline.py \
    tests/test_phase2_acceptance_tools.py tests/test_live_seven_feed.py -q'
docker compose -p sbnext-accept-20261202 -f docker-compose.rebuild.yml \
  -f docker-compose.acceptance.yml exec -T workspace \
  python3 -m streambharat.live_pipeline --print-plan \
    --delta-root /tmp/plan-check >/dev/null && echo PLAN_OK

# 3) Full deterministic Phase 2 acceptance (preflight, gate, chaos, stop,
#    resume, reconcile, serve, verify; exits 0 only on a full pass).
#    PHASE2_REBUILD=1 additionally rebuilds the image and recreates containers.
bash scripts/run_phase2_acceptance.sh
# Evidence: logs/phase2_acceptance/<stamp>/<run-id>/ (gate JSONs, producer
# reports, snapshots, reconciliation, verifier report, acceptance-report.json)
# Delta root: lake/live_demo/<run-id>/ (never delete; preserve on failure).
```

Acceptance criteria are unchanged: all 21 queries healthy during live operation, zero failed queries, seven feeds publishing with zero delivery errors, complete Bronze/DLQ/live output contracts, healthy metrics writer, PostgreSQL refresh, checkpoint continuity with advancing commits after resume, and verifier exit code 0.

1. Inspect the actual Spark startup and readiness state for all 21 query objects; do not infer that the pipeline is ready from the driver process being alive.
2. Find and remove excessive per-query startup/first-batch contention. Review Spark executor allocation, number of simultaneous queries, per-query processing intervals, Kafka partition parallelism, Delta commits, stateful session/ad joins and repeated per-query actions. Do not solve this only by increasing timeouts.
3. Keep the shared worker allocation within the observed 2-core/2-GiB budget. Confirm the driver can reach worker resources and that the serving process's local[1] mode is applied as intended.
4. Verify the metrics listener does not compete excessively with business queries. Measure queue depth, write duration, dropped batches and writer health; test batch coalescing and bounded close behaviour.
5. Make shutdown deterministic: stop producer first, allow bounded drain, stop queries once, wait for query termination, drain/detach metrics while Spark is still available, then stop Spark. Preserve checkpoints and report the real configured timeout.
6. Verify resume from the same Phase 2 run root/checkpoints and prove new source offsets/Delta commits after resume.
7. Run the complete Phase 2 acceptance script only when the above checks pass. Require all 21 queries healthy, no failed queries, seven feeds active, zero producer delivery errors, populated live Delta outputs, metrics freshness, serving updates, restart continuity and final verifier exit code 0.

### P1 — finish business-facing BI acceptance
- Verify dashboard cards have non-empty data and the correct source tables.
- Complete chart type, KPI hierarchy, filters, drill-through, cross-filtering and live freshness indicators.
- Capture actual Metabase screenshots and test interactions, not just saved-question existence.

### P1 — accept original Workbook Q1–Q20
- Obtain the external course archive and reference data.
- Run source inventory/preflight; execute Q1–Q16, Q19 and Q20; start file-based Q17/Q18 separately.
- Validate every output schema, grain, key, null/duplicate rule, count and reference total.
- Keep this acceptance separate from synthetic hybrid results.

### P1/P2 — performance, resilience and orchestration
- Build reproducible 100k / 1m / 5m event and documented 5-GiB source profiles.
- Record hardware/configuration, throughput, p50/p95 latency, Kafka lag, Spark durations, CPU/memory, state-store size and Delta file growth.
- Exercise broker interruption, producer backpressure, malformed/late/duplicate replay, PostgreSQL outage, checkpoint recovery and serving retries.
- Execute optional Airflow full-refresh/date-sliced DAGs with retries and idempotent reruns.

### P2 — production/cloud hardening
- Remove development credentials; review secrets, roles, authentication, TLS, network boundaries and data access.
- Define retention, backups, restore, disaster recovery, alerts and operational runbooks.
- Design multi-broker Kafka, scalable Spark, PostgreSQL HA and Metabase availability from measured workload results.
- Only then size/deploy AWS services. No cloud production deployment is currently accepted.

## 6. Preservation rules

- Do not delete or overwrite lake/acceptance-20261202-retry2, any lake/live_demo/phase2-* root, or their checkpoints.
- Do not delete the logs/phase2_acceptance/* or logs/hybrid_runs/acceptance-20261202-retry2 evidence.
- Do not reset Kafka offsets, drop persistent volumes, or replay a prior source into the same state as a claimed clean-room run.
- Do not commit .env, secrets, original raw data, generated sources, Delta files, checkpoints or runtime logs.
- Do not call a feature accepted because files/classes/topics exist; require runtime evidence and a recorded acceptance report.

## 7. Git and local synchronization note

The branch implementation/evaluator-ready-platform was created on GitHub from main for this documentation handoff. The source-code changes described in Section 3F were made in the user's local working tree during the engineering session. They have **not** been independently verified as committed or pushed. Before syncing:
1. Inspect git status --short and git log --oneline --decorate -5.
2. Preserve the current working tree with a named stash if there are uncommitted/untracked changes.
3. Fetch the remote branch, rebase the local branch onto it, then restore the stash and resolve any README/doc conflicts carefully.
4. Review the complete diff, run tests and commit/push the source-code changes separately. Do not stage ignored data or local runtime output.

### 7.1 Reconciliation performed (2 December continuation session)

- `git ls-remote origin` confirmed `implementation/evaluator-ready-platform` = `85e0ebf` (same commit as this checkout's base) and `main` = `9b6a592`. No `arena/*` branch existed remotely before this session.
- The sandbox checkout of `arena/6664dc2f-streambharat-next` (base `85e0ebf`) had a **clean worktree**: none of the Section 3F "local changes" (run_phase2_acceptance.sh, the local live_pipeline.py, the monitoring batching patch, the stop-timeout and idempotent-signal patches) were present in the remote or in this checkout. They exist only in the user's local Windows worktree.
- Because that local state is not visible from here, the consolidated Phase 2 stabilization was re-implemented from the committed building blocks and committed on `arena/6664dc2f-streambharat-next` (see Section 3F, "Committed re-implementation"). The committed `monitoring.py` on the remote tip was also found corrupted (duplicated `close()` definition, no writer thread); the rewrite fixes it.
- **Sync guidance for the user's Windows worktree:** the committed re-implementation and the local uncommitted patches solve the same problems with different code. Do not merge both blindly. Recommended: keep the local worktree's runtime evidence (logs, checkpoints, Delta roots) untouched; fetch this branch; when adopting it, let the committed `src/streambharat/monitoring.py`, `src/streambharat/live_pipeline.py`, `scripts/run_phase2_acceptance.sh`, `scripts/phase2_tools.py`, `scripts/verify_phase2_acceptance.py`, `scripts/stop_live_demo.sh`, `docker-compose.acceptance.yml` and the producer fix supersede the local variants, and re-run the P0 validation sequence above. Any behavioral difference the local version had (e.g. its exact 21-query composition or trigger values) should be reconciled explicitly against the committed `--print-plan` output before the acceptance run.
- **Observed host state (2 December, after the first P0 attempt):** the host worktree was on `implementation/evaluator-ready-platform` with an **unmerged `README.md`** (a blocked `git commit`), local-only variants of `scripts/run_phase2_acceptance.sh` / `docker-compose.acceptance.yml` (its output differs from the committed launcher), and a **stale workspace image** ("Missing workspace dependencies: pyspark, delta, confluent_kafka, psycopg2"). Host Python 3.12 has no pytest/pyspark — all Python validation must run inside the workspace container. Recovery + build + verify sequence is the P0 block in Section 5; the Arena branch was merged into `implementation/evaluator-ready-platform` via pull request so a plain `git pull --ff-only` brings the full implementation onto the host.

## 8. Authoritative run paths

- Earlier integrated hybrid data: data/hybrid/integration.
- Accepted 2 December batch source: data/hybrid/acceptance-20261202/source.
- Accepted 2 December Phase 1 Delta: lake/acceptance-20261202-retry2.
- Phase 1 final report: logs/hybrid_runs/acceptance-20261202-retry2/run-summary.json.
- Latest failed Phase 2 Delta: lake/live_demo/phase2-20261202T083639Z-69372.
- Latest failed Phase 2 logs: logs/phase2_acceptance/20261202T083639Z-69372/20261202T083639Z-69444.
- Current acceptance compose project: sbnext-accept-20261202.

---

**Release statement:** StreamBharat-Next has an accepted synthetic batch + BI milestone. Its continuous live stream/recovery milestone remains open, as do original Workbook Q1–Q20 acceptance, final dashboard UX, measured performance, full resilience, Airflow runtime acceptance and production/cloud readiness.
