# StreamBharat-Next — implementation ledger and acceptance status
**Status date:** 2 December 2026  
**Repository:** Er-Ishan-Srivastav/StreamBharat-Next  
**Working branch:** implementation/evaluator-ready-platform  
**Purpose:** handoff-grade record of the architecture, completed work, verified evidence, local-only changes, failed acceptance attempts, and remaining implementation gates.

> **Current delivery state:** the synthetic batch + BI path has a recorded passing acceptance. The continuous live-streaming path is implemented and has successfully started its producer/chaos scenario, but Phase 2 is **not accepted**: the resumed pipeline did not register all 21 streaming queries healthy within the 90-second startup gate. Do not present live streaming, full Workbook Q1–Q20, performance, or production readiness as complete.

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

**Local changes applied but not yet runtime-accepted**
- scripts/run_phase2_acceptance.sh: optional Git metadata; shutdown-in-progress guard in the acceptance failure handler.
- scripts/start_live_demo.sh: PostgreSQL serving Spark process is configured to use local[1], leaving the shared Spark worker for the 21-query live pipeline.
- src/streambharat/live_pipeline.py and src/streambharat/serve_postgres.py: termination handlers were made idempotent so a repeated signal does not intentionally raise another KeyboardInterrupt during cleanup.
- scripts/stop_live_demo.sh: configurable stop timeout (default 300 seconds) and timeout-aware warning text.
- src/streambharat/monitoring.py: metrics writer batches queued metric rows (default maximum 5,000 rows), applies a bounded queue drain (default 90 seconds), and uses a bounded writer-thread join (default 15 seconds). These changes were syntax/compile checked but not yet proven by a successful Phase 2 acceptance run.
- The metrics queue had previously become full and logged dropped metric batches. The latest batching patch is intended to reduce Delta write amplification; its effect remains to be measured.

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

## 5. Next implementation phases — ordered

### P0 — close Phase 2 runtime acceptance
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
