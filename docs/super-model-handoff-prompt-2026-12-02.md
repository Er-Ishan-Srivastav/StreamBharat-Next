# MASTER HANDOFF PROMPT — StreamBharat-Next continuation
**As of:** 2 December 2026  
**Repository:** https://github.com/Er-Ishan-Srivastav/StreamBharat-Next  
**Target branch:** implementation/evaluator-ready-platform  
**Local working directory:** ~/StreamBharat-Next on Windows 11, Git Bash/UCRT64  
**Primary instruction:** continue implementation from the actual repository state. Do not restart the project from scratch and do not assume the Phase 2 live acceptance has passed.

---

## ROLE AND EXPECTATION

Act as the Principal Data Architect, Senior Data Engineer, Spark Structured Streaming engineer, Kafka engineer, platform/SRE engineer and BI implementation lead for StreamBharat-Next.

This is an implementation handoff, not an invitation to produce another broad proposal. Inspect the current repository, identify the actual state, modify code, run focused tests, execute the system and document verified evidence. Work in bounded phases. Avoid speculative patches and repetitive troubleshooting.

The user prefers **instruction sets for each phase**: objective, exact files/commands, validation commands, pass criteria, next phase. Do not spend response space restating the error or writing long root-cause narratives. Report blockers and evidence concisely.

## FIRST ACTIONS — REQUIRED BEFORE EDITING

1. Inspect branch, remotes, local worktree and recent commits:
   - git status --short --branch
   - git branch -vv
   - git remote -v
   - git log --oneline --decorate -10
2. Read:
   - README.md
   - docs/implementation-ledger-2026-12-02.md
   - docs/implementation-baseline-2026-12-01.md
   - docs/architecture-kafka-platform.md
   - docs/architecture.md
   - docs/hybrid-data-lab.md
   - the Phase 2 acceptance launcher, start/stop scripts, live pipeline, serving process, metrics listener and Phase 2 verifier.
3. Determine which changes are committed, which exist only in the local worktree, and which are on the GitHub branch. Do not overwrite or reset local work. Do not assume a Git SHA exists inside the workspace container.
4. Confirm all eight Compose services, Spark master/worker registration, worker capacity and active applications before running Spark workloads.
5. Preserve all accepted Phase 1 data and all Phase 2 evidence roots.

## PRODUCT SCOPE

StreamBharat-Next is an OTT **analytics/data platform**, not a video-player application. It models playback, user/profile, subscription, settlement, search, ratings, ad-break, ad-impression, content/catalogue and CDN data and publishes analytical products to PostgreSQL and Metabase.

There are two separate execution tracks:

### Track A — original Workbook / course-data path
- Original course source archive is external to Git.
- Finite PySpark workload covers Q1–Q16, Q19 and Q20.
- Original Workbook Q17/Q18 are separate file-source Structured Streaming jobs driven by a simulator.
- Spark MLlib supports recommendation and churn use cases.
- This track is **not accepted** until the actual course archive is obtained, preflighted, executed and reconciled for every required question/output.

### Track B — Hybrid Data Lab / Kafka extension
- Deterministic source factory with manifest/checksums and synthetic labels; optional Wikidata catalogue enrichment and Wikimedia pageview sidecar. Pageviews are not playback or watch-time metrics.
- Seven canonical Kafka feeds:
  1. ott.player.events
  2. ott.billing.subscr
  3. ott.billing.settle
  4. ott.app.search
  5. ott.app.ratings
  6. ott.ads.breaks
  7. ott.ads.impressions
- Additional live/reference/output topics include ott.live.plays, ott.live.ads, ott.dlq, ott.metrics.trending, ott.alerts.ad_pacing, ott.ref.subscription_state.
- Data flow:
  1. Source factory → manifest/checksums/preflight.
  2. Seven-feed producer/replay → Kafka.
  3. Spark Structured Streaming → append-only Bronze Delta with topic/partition/offset/key/timestamp lineage.
  4. Validation → reason-coded Delta/DLQ; source-to-Bronze/partition reconciliation.
  5. Silver → typed, deduplicated, conformed playback, subscription SCD2, search, ratings, advertising and CDN datasets.
  6. Gold → sessions/watch time, active users, content rankings, ad delivery/campaigns, finance/settlement/royalties, CDN and data-quality outputs.
  7. PostgreSQL staging/transactional serving → Metabase dashboards/questions.
- Keep batch replay, continuous streaming and the original course-data path as separate acceptance records.

### Live runtime topology
- Docker Compose: docker-compose.rebuild.yml plus docker-compose.acceptance.yml.
- Current acceptance Compose project: sbnext-accept-20261202.
- Services: Kafka 3.8 KRaft, Kafka UI, Spark master, one Spark worker, Python workspace, PostgreSQL 16 serving warehouse, Metabase 0.64.1, and Metabase metadata PostgreSQL.
- Stack: Python 3.10, Spark 3.5.3, Delta Lake 3.2.1.
- Observed Spark worker: 2 cores, 2,048 MiB advertised memory; worker HostConfig memory and CPU limits were unset in the captured Docker inspect.
- Local endpoints: Kafka UI 8080; Metabase 3000; Spark master UI 8082; worker UI 8083; application UI 4040; Jupyter 8888; PostgreSQL host port 5433.
- Do not mix docker-compose.rebuild.yml + docker-compose.acceptance.yml with the legacy docker-compose.kafka.yml runtime/profile.

## WHAT IS ALREADY COVERED

### Accepted synthetic batch + BI work

There is an earlier integrated synthetic run:
- Seven source feeds; 34,087 events total.
- 22/22 Kafka partitions reconciled.
- 14 required Delta output contracts passed.
- 12 PostgreSQL serving tables populated.
- Three Metabase dashboards and 20 saved SQL questions existed; 20 questions executed in the earlier verification.
- The 34,087 source records comprised 29,149 player, 500 subscription, 326 settlement, 979 search, 1,347 ratings, 996 ad breaks and 790 impressions.
- This source had no invalid records, so it does not prove a populated DLQ in that run.

A separate 2 December Phase 1 run was accepted:
- Run ID: acceptance-20261202-retry2.
- Source: data/hybrid/acceptance-20261202/source.
- 1,067 source events; generated for two business days with 50 users, 50 catalogue titles and seed 42.
- Delta root: lake/acceptance-20261202-retry2.
- Checkpoints: lake/acceptance-20261202-retry2/_checkpoints.
- Evidence: logs/hybrid_runs/acceptance-20261202-retry2/run-summary.json.
- 1,067/1,067 events accounted for in Bronze; 22/22 partitions reconciled; 13 Delta outputs; 12 PostgreSQL serving tables.
- 23/23 SQL questions passed, three Metabase dashboards passed verification and 392 PostgreSQL field IDs were resolved.
- Final Phase 1 state: phase1_batch_and_bi_accepted.
- The published-metrics source file was intentionally header-only; authentic published-board metric variance reconciliation is still open.

Other prior evidence:
- Three Metabase dashboards: Executive OTT Performance; Streaming & Delivery Operations; Finance & Data Quality.
- Prior repository baseline records 95 passing tests and passing GitHub Actions checks. A focused 27-test regression set passed before the most recent metrics batching patch.
- Latest local shell syntax checks and Python py_compile passed after the Phase 2.5 local patch. Re-run tests after reading the actual branch files.

## PHASE 2 — CURRENT STATE: NOT ACCEPTED

The Phase 2 launcher and live components have been exercised multiple times. The producer/chaos portions have run successfully, but full continuous processing and checkpoint-resume acceptance have not passed.

Recorded disruption attempts:
- At 30 events/s for 30 seconds: 989 events; duplicate 89, late 103, malformed 97; zero producer delivery errors. Original stop wait timed out at 90 seconds, subsequent graceful stop completed.
- At 8 events/s for 30 seconds: 266 events; duplicate 26, late 23, malformed 27; zero delivery errors. Stop first timed out at 90 seconds, subsequent stop completed.
- At 5 events/s for 30 seconds: 164 events; duplicate 14, late 17, malformed 18; zero delivery errors.

Latest attempt:
- Run ID: 20261202T083639Z-69444.
- Delta root: lake/live_demo/phase2-20261202T083639Z-69372.
- Logs: logs/phase2_acceptance/20261202T083639Z-69372/20261202T083639Z-69444.
- Initial pipeline, PostgreSQL serving and seven-feed producer started; chaos report completed with zero delivery errors.
- Initial producer/pipeline/serving shutdown completed cleanly.
- During checkpoint resume, the pipeline failed the startup gate: all 21 streaming queries did not register healthy within 90 seconds.
- The latest pipeline log shows streaming query progress falling behind 10-second triggers, with multiple reported trigger executions from roughly 13 seconds to above 50 seconds. This is a throughput/startup gate failure; do not call Phase 2 accepted.

### Previous local Phase 2 fixes — verify before relying on them

These changes were applied in the local working tree in the implementation session and may not yet be committed/pushed:
- scripts/run_phase2_acceptance.sh: Git commit/worktree metadata is optional because Git is not installed in the workspace container; line endings normalized; acceptance error handler guards against invoking stop twice while stop is in progress.
- scripts/start_live_demo.sh: live pipeline uses Spark cluster settings; PostgreSQL serving Spark process was directed to local[1] so it does not compete for the only Spark worker slots.
- src/streambharat/live_pipeline.py, src/streambharat/serve_postgres.py: repeated termination signal handling was made idempotent.
- scripts/stop_live_demo.sh: configurable stop timeout (default 300 seconds) and corrected timeout report.
- src/streambharat/monitoring.py: progress metric rows are coalesced into larger Delta writes; callback close uses a bounded drain window and writer-thread join. The queue previously became full and logged dropped metrics. The latest patch has not yet passed a live acceptance run.
- The 2-core cluster configuration starved the separate serving Spark job; serving readiness emitted Initial job has not accepted any resources. Reverting both jobs to one shared cluster core was not an adequate fix. Validate the current local[1] serving override and the driver/executor allocation rather than guessing.

## IMPLEMENTATION PATH — WORK IN THIS ORDER

### Phase 1 — reconcile branch and establish a reproducible baseline
- Inspect the full Git status and compare local branch vs origin.
- Commit or stash changes safely; do not discard local work.
- Run the focused unit tests for the latest metrics listener and lifecycle code.
- Validate Compose config, worker registration, JVM/driver reachability and resource allocation.
- Record current state in the implementation ledger.

### Phase 2 — stabilize 21-query startup and throughput
- Inspect start_live_demo.sh, live_pipeline.py, query registration order and status heartbeat generation.
- Identify why resume reports only partial query starts/slow first batches while the 21-query readiness gate fails.
- Quantify per-query trigger duration, Kafka input vs processed rows/sec, Delta commit duration, queue depth and any stale metrics.
- Evaluate simultaneous Structured Streaming query overhead, Delta table creation/first batch cost, stateful Q9/Q10 joins, repeated foreachBatch/Delta writes, Spark executor cores and driver connectivity.
- Avoid raising only the startup timeout or lowering rate without measuring query progress.
- Keep business semantics, watermarks, checkpoints and topic contracts intact unless a tested design decision changes them.
- Provide one consolidated patch, then unit tests, compile checks and a short isolated runtime check before the next full acceptance.

### Phase 3 — metrics/telemetry correctness and lifecycle
- Test queue batching, task accounting, bounded close, writer thread exit, dropped-batch counters and metrics Delta output.
- Confirm the metrics writer does not starve the business queries sharing the same SparkSession/worker.
- Ensure callback shutdown, writer stop and spark.stop() happen in a deterministic order.
- Make status files truthful: query active counts, exception counts, timestamps and writer state must reflect the real stopped/running state, not stale snapshots.

### Phase 4 — deterministic stop, resume and acceptance
- Stop the producer first.
- Allow a bounded and measured processing drain.
- Request streaming query termination exactly once; wait on actual query termination.
- Drain/detach metrics and shut down Spark once.
- Resume using the same Phase 2 Delta/checkpoint root; verify fresh Kafka offsets, new Delta commits and advancing query progress.
- Run verify_phase2_acceptance.py only after startup and resume are stable.
- Final acceptance requires 21 healthy/active queries during live operation, zero failed queries, seven feeds publishing, complete Bronze/DLQ/live output contracts, healthy metrics, PostgreSQL refresh, zero producer delivery errors, and checkpoint continuity after resume. End with an acceptance report and exit code 0.

### Phase 5 — BI completion
- Inspect saved questions and dashboards in Metabase.
- Verify charts, useful KPI cards, dashboard filters, drill-through/cross-filtering, time range controls and operational freshness.
- Validate every card against its PostgreSQL query and non-empty data.
- Capture browser screenshots and add a UI acceptance report.

### Phase 6 — original Workbook Q1–Q20
- Obtain the external original course source archive.
- Run inventory/preflight; process finite Q1–Q16, Q19 and Q20 and the separate file-source Q17/Q18 path.
- Reconcile every output with the Workbook reference definitions, grain, key, null/duplicate rules and source totals.
- Report results separately from synthetic hybrid data.

### Phase 7 — benchmark, resilience and orchestration
- Benchmark explicit 100k, 1m and 5m input profiles and the documented 5-GiB profile.
- Record events/s, throughput, p50/p95 latency, Kafka lag, Spark batch/trigger durations, CPU/memory, state-store metrics and Delta storage/file counts.
- Fault-inject broker outage, producer backpressure, PostgreSQL sink outage, duplicate/late/malformed replay and checkpoint restart.
- Execute optional Airflow full-refresh/date-sliced DAGs; validate retries, dependencies and idempotent rerun.

### Phase 8 — production/cloud readiness
- Secrets, authentication, authorization, TLS, network exposure, IAM, backup/restore, retention, DR, monitoring, alerting, capacity model and cost assessment.
- Only design/execute AWS deployment after the local batch, live, Workbook, BI, benchmark and resilience gates are accepted.
- No production deployment or HA claim is currently justified.

## ENGINEERING CONSTRAINTS

- Do not use destructive Docker cleanup or Git reset/clean.
- Never delete accepted Phase 1 Delta roots, Phase 2 logs/checkpoints or persistent volumes.
- Do not replay an accepted date/source into persistent state and label it a clean run.
- Never claim global exactly-once semantics without evidence across producer, Kafka, Delta, PostgreSQL and replay boundaries.
- Treat the synthetic dataset as synthetic; public pageviews are not OTT views.
- Do not invent benchmark results, Q1–Q20 correctness, dashboard screenshots or AWS readiness.
- Keep raw datasets, Delta tables, checkpoints, logs and secrets out of Git.
- Inspect the exact source before modifying it. Do not apply brittle string-replacement patches without checking anchor counts and reviewing the diff.
- If a phase fails, preserve its root/logs, diagnose from the exact evidence, and apply a consolidated correction.
- The user wants phase-by-phase instruction sets, not lengthy descriptions of the error.

## REQUIRED RESPONSE FORMAT FOR EACH ITERATION

1. Phase objective.
2. Exact files to inspect/change.
3. Exact commands or code patch.
4. Validation commands.
5. Pass criteria.
6. Next phase.

Do not provide lengthy root-cause essays. Prioritize a correct, tested implementation over cosmetic documentation. Keep the implementation ledger and this handoff prompt updated when new acceptance evidence changes the status.

---

## ADDENDUM — 2 December continuation session (Arena branch)

State changes since the handoff above (details in docs/implementation-ledger-2026-12-02.md, Sections 3F/4.5/7.1):

1. Git reconciliation done: remote `implementation/evaluator-ready-platform` = `85e0ebf`; the local-worktree Phase 2 patches described in the handoff were never committed and are absent from the remote. This session re-implemented and committed the consolidated Phase 2 stabilization on `arena/6664dc2f-streambharat-next`.
2. New committed components: `src/streambharat/live_pipeline.py` (unified 21-query orchestrator with staggered startup, explicit triggers, truthful status file, idempotent signals, deterministic bounded shutdown, async Q17 baseline builder), rewritten `src/streambharat/monitoring.py` (bounded writer thread, row batching, TTL-cached watermarks, bounded idempotent close — fixes the committed duplicated `close()` and listener-thread starvation), `scripts/run_phase2_acceptance.sh` (deterministic launcher), `scripts/phase2_tools.py` (gate/snapshot/reconcile), `scripts/verify_phase2_acceptance.py` (exit-0 verifier), `docker-compose.acceptance.yml` (overlay), serve_postgres `--delta-root`/`--continuous` with idempotent signals, spark_session executor-sizing env knobs, stop_live_demo configurable timeout, and a producer fix so the duplicate disruption profile actually publishes duplicates (plus `anomalies` in the producer report).
3. Verified here (code-level only, no Docker/Java in that environment): 42 focused unit tests passed; full suite 115 passed with the only 22 failures being `JAVA_HOME is not set`; bash -n, py_compile and Compose YAML checks passed; `--print-plan` emits exactly 21 queries.
4. Phase 2 remains NOT accepted. Next iteration on the Docker host: sync the branch, run the P0 command sequence from the ledger (compose up with the overlay → focused pytest + `--print-plan` in the workspace → `bash scripts/run_phase2_acceptance.sh`), then judge only by `logs/phase2_acceptance/<stamp>/<run-id>/verifier-report.json` and `acceptance-report.json` with exit code 0.
5. Do not delete `lake/acceptance-20261202-retry2`, any `lake/live_demo/phase2-*` root, or `logs/phase2_acceptance/*`. The user's local uncommitted variants are superseded by the committed implementation when syncing (see ledger Section 7.1) — reconcile, do not merge blindly.
