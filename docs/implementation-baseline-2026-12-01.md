# StreamBharat-Next — implementation baseline and remaining roadmap

**Status date:** 1 December 2026  
**Repository:** [Er-Ishan-Srivastav/StreamBharat-Next](https://github.com/Er-Ishan-Srivastav/StreamBharat-Next)  
**Branch:** \`main\` only  
**Reviewed HEAD before this status refresh:** \`2075ef878a73a19bcbaf8d58475ff710b7cba2fc\`  
**Status:** synthetic hybrid batch acceptance passed locally; Docker environment operational; live-stream, BI polish, full course-data and scale/production gates remain open.

> This document supersedes the earlier forensic snapshot wording that described the implementation branch as unmerged. The implementation branch was merged into \`main\` through PR #1. This page records the repository state after that integration and the subsequent Docker/Jupyter maintenance.

## 1. Executive summary

StreamBharat-Next now has a single canonical GitHub repository with a single \`main\` branch. The evaluator-ready implementation branch was merged, the remote feature branch was removed, and the older \`StreamBharat\` repository was archived to preserve its history.

The project has two related but distinct workstreams:

1. The original OTT workbook implementation (Q1–Q20), whose full execution against the external course dataset is still not evidenced.
2. The Hybrid Data Lab and Kafka ETL extension, which generates reproducible synthetic OTT activity, optionally enriches the catalogue from public sources, and processes seven source feeds through Kafka, Delta Lake, PostgreSQL and Metabase.

The most recent integration acceptance used a synthetic dataset and processed **34,087 events**. Source-to-Bronze counts matched, all **22 Kafka topic partitions** reconciled with zero count delta, **14 required Delta output contracts** passed, and **12 PostgreSQL serving tables** were populated and verified.

The Docker stack is operational locally. Its eight containers were brought back online after a coordinated SIGTERM shutdown; no OOM termination was reported. Kafka and PostgreSQL health checks passed, Spark Master reported one ALIVE worker (2 cores / 2 GiB), and the tested HTTP endpoints returned 200. JupyterLab was upgraded to 4.6.6 in the shared Spark image, the HTTPX extension-manager warning disappeared, and \`pip check\` passed.

**This is a strong local engineering baseline, not a production-ready platform.** Continuous-stream end-to-end acceptance, complete interactive dashboards, the supplied course-data run, performance baselines, full resilience drills, Airflow runtime acceptance and cloud deployment remain open.

## 2. Repository and delivery state

| Item | Current state |
|---|---|
| Canonical repository | \`Er-Ishan-Srivastav/StreamBharat-Next\` |
| Default branch | \`main\` |
| Branch inventory | One branch: \`main\` |
| Implementation integration | PR #1 merged; merge commit \`1e06ec464d13ffb58f1cae792ca1ecbcd308963a\` |
| Implementation branch | Deleted after merge |
| Latest pre-status maintenance commit | \`2075ef878a73a19bcbaf8d58475ff710b7cba2fc\` |
| Legacy repository | \`Er-Ishan-Srivastav/StreamBharat\` archived; retained as historical read-only repository |
| CI evidence | Python tests and Kafka ETL validation passed on the merged implementation PR |
| Local tests | 95 tests passed after the implementation integration |

The current documentation refresh should be the next single commit on \`main\`. No force-push or branch rewrite is required.

## 3. Implementations achieved

### 3.1 Hybrid data factory and provenance

Implemented repository components include:

- Synthetic catalogue and OTT activity generation with a reproducible seed and manifest.
- Optional Wikidata-backed film catalogue fetcher and optional Wikimedia pageview signal.
- Separate source provenance labels for public catalogue attributes and generated scenario attributes.
- Source preflight, file checksums, date-range checks and run-specific evidence directories.
- Seven canonical feed source families: player, subscriptions, settlements, search, ratings, ad breaks and ad impressions.
- Generated CDN log families in two different provider-style formats and generated reference tables.

**Boundary:** user/profile/activity, partner/tier/licence, settlement, advertising and CDN data remain scenario data. Wikimedia pageviews are an optional prior-period sampling signal; they are not OTT plays or watch time. The source factory does not recreate the missing original course archive or establish full Q1–Q20 equivalence.

### 3.2 Kafka, Bronze, DLQ and reconciliation

Implemented:

- Kafka KRaft local broker configuration and topic contracts.
- Seven source-feed topics plus dedicated live/metrics/alert and compacted reference/state topics.
- Deterministic replay producer and source feed contracts.
- Append-only Bronze ingestion with source/topic/partition/offset lineage.
- Validation and DLQ routing components.
- Topic-partition offset reconciliation against retained Kafka offsets.

Locally verified in the 34,087-event hybrid run:

| Feed | Count |
|---|---:|
| Player events | 29,149 |
| Subscription events | 500 |
| Billing settlements | 326 |
| Search | 979 |
| Ratings | 1,347 |
| Ad breaks | 996 |
| Ad impressions | 790 |
| **Total** | **34,087** |

All seven feed counts matched the Bronze totals. The reconciliation report covered **22 partitions**, all with \`reconciled=true\` and \`count_delta=0\`.

The earlier compact synthetic demo exercised DLQ routing with two deliberately invalid events. The larger 34,087-event run had no invalid records to persist, so it did not produce a populated DLQ Delta table. Do not use the zero-invalid integration run as evidence that the DLQ failure path was re-exercised at that scale.

### 3.3 Silver and Gold analytics

Implemented transformation areas include:

- Player schema conformance, deduplication and device-clock handling.
- Subscription lifecycle/SCD2 processing.
- Engagement aggregates, active users, title rankings, viewing sessions and content drop-off.
- Ad break/impression matching, delivery and campaign aggregates.
- Settlement reconciliation and quarterly royalties.
- CDN log parsing, egress and cost analytics.

The integration output verifier passed **14 required Delta output contracts**. Representative output counts recorded for that run:

| Gold / serving output | Rows |
|---|---:|
| \`watch_time_daily\` | 3,351 |
| \`active_users_daily\` | 16 |
| \`top_titles_daily\` | 492 |
| \`viewing_sessions\` | 3,333 |
| \`content_dropoff\` | 1,261 |
| \`ad_delivery\` | 996 |
| \`campaign_daily\` | 84 |
| \`ad_fill_rate_hourly\` | 124 |
| \`revenue_reconciliation\` | 326 |
| \`royalties_quarterly\` | 8 |
| \`cdn_egress_daily\` | 156 |

The CDN run processed **25,816 request records** and produced **8,904 hourly aggregates**. These are synthetic-run results and not real production traffic measurements.

### 3.4 PostgreSQL and Metabase

Implemented:

- PostgreSQL 16 warehouse schema, staging/upsert publish pattern and serving views.
- Metabase connection/bootstrap automation.
- Three dashboard definitions and 20 saved SQL questions.
- Dashboard bootstrap changes to update managed cards in place, preserve card IDs, retain unrelated dashboard cards and use a 24-column-safe layout.
- Warehouse SQL verification and Metabase resource verification scripts.

Locally verified evidence:

- **12** required PostgreSQL serving tables were populated.
- **20/20** committed warehouse SQL questions executed successfully in the previously verified local BI pass.
- **3** dashboards and **20** saved questions were present and verified.

**Known presentation gap:** the bootstrap payload still creates cards with \`display: table\` and empty visualization settings. \`scripts/refine_metabase_visuals.py\` exists, but its execution and the resulting dashboard experience have not been signed off. The current dashboards should not be described as a finished, fully interactive/live BI product. Filters, drill-through, chart selection, KPI hierarchy, operational freshness and screenshot-based UI review remain to be completed.

### 3.5 Live producer and streaming observability

Implemented in the repository:

- \`producers/live_seven_feed.py\`: deterministic synthetic producer for the seven canonical source feeds.
- Configurable events per second, run duration, seed, normal/high-load/disruption profiles and dry-run JSONL sink.
- Kafka sink configured for idempotent production, acknowledgements and compression.
- Producer contract tests for feed payloads, deterministic generation, optional disruption and JSONL envelopes.
- Streaming metrics listener with topic/partition lag, rows/sec, event-time freshness and batch-duration fields.
- Callback lifecycle guard: active progress callbacks are tracked; shutdown stops accepting new callbacks and waits for in-flight writes before listener detachment.
- DLQ timestamp parsing accepts ISO timestamps with timezone offsets.

Regression tests cover the monitoring callback drain/detach behaviour and the seven-feed producer contract.

**Not yet demonstrated end-to-end:** running the continuous producer together with Q9/Q10 session/ad processors and Q17/Q18 trending/pacing jobs against isolated checkpoints; observing a populated metrics Delta sink; verifying live dashboards; and proving restart/late-event/replay behaviour over a sustained run.

### 3.6 Docker and workspace maintenance

The currently validated isolated stack is launched with:

\`\`\`bash
docker compose -p sbnext -f docker-compose.rebuild.yml up -d --build
\`\`\`

It contains eight services:

- Kafka
- Kafka UI
- PostgreSQL serving warehouse
- PostgreSQL Metabase application database
- Metabase
- Spark Master
- Spark Worker
- Jupyter workspace

Local verification on 1 December 2026:

- Compose configuration validated.
- All eight services were running after restart/recreation.
- Kafka health check passed and the broker listed the expected application topics.
- PostgreSQL accepted authenticated connections to \`ottdw\` as user \`ott\`.
- Spark Master reported \`ALIVE\` and one worker with 2 cores and 2 GiB.
- Kafka UI, Metabase, Spark Master UI and Spark Worker UI each returned HTTP 200.
- All eight services use \`restart: unless-stopped\` in \`docker-compose.rebuild.yml\`.
- The custom \`streambharat-spark:3.5.3\` image was rebuilt successfully.
- JupyterLab was upgraded from 4.3.0 to 4.6.6; HTTPX remained at 0.29.0; \`python3 -m pip check\` reported no broken requirements.
- The earlier Jupyter PyPI extension-manager \`AsyncClient(..., proxies=...)\` warning disappeared.
- Age-filtered Docker build-cache cleanup reclaimed 929.1 MB. Persistent volumes were not pruned.

The stack has three named \`sbnext\` volumes for Kafka, PostgreSQL and Metabase data. Preserve them. \`docker-compose.kafka.yml\` is a separate, older topology referenced by some helper scripts; operators must select a Compose profile deliberately and not mix its ports/volumes with the \`sbnext\` profile.

## 4. Validation evidence and boundaries

| Evidence | Result | Interpretation |
|---|---|---|
| Hybrid source preflight | Passed | Generated source files satisfy the run's source contracts |
| Source to Bronze | 34,087 / 34,087 | Seven-feed count match |
| Kafka offset reconciliation | 22 / 22; zero delta | All retained topic-partition ranges reconciled |
| Required Delta contracts | 14 passed | Required outputs present and met verifier constraints |
| PostgreSQL serving | 12 tables populated | Required local serving outputs verified |
| Warehouse SQL | 20 / 20 queries executed | Prior local BI SQL verification |
| Metabase resources | 3 dashboards / 20 saved questions | Resource setup verified; visual polish is not complete |
| Python tests | 95 passed | Local test suite after implementation merge |
| GitHub Actions | Python tests + Kafka ETL validation passed | CI checks on merged implementation PR |
| Docker stack | 8 containers running | Local operational check on Docker Desktop |
| Spark | Master ALIVE; 1 worker | One-worker local cluster only |

The **34,087-event integration run** is the current batch acceptance evidence. A separate **20-user compact demo** from 27 November recorded 241 source/Bronze records, two invalid records in the DLQ, 22-partition reconciliation, 12 PostgreSQL tables, 20 SQL questions and three dashboards. The older details are retained in [project-status-and-validation.md](project-status-and-validation.md) as historical evidence; those two run profiles must not be conflated.

### Explicitly not evidenced

- Execution of the original supplied course dataset under \`data/raw/\`.
- Complete Q1–Q20 execution and reconciliation against course-data references.
- A clean-room repeat of the 34,087-event pipeline on a fresh isolated Kafka/checkpoint/Delta/PostgreSQL environment after all fixes.
- Full live-stream acceptance for Q9, Q10, Q17 and Q18.
- A populated and sustained \`stream_metrics\` operational sink feeding live BI.
- Fully charted/filtered/drillable Metabase dashboards validated with live data.
- Reconciliation to authentic published board metrics; \`published_metrics.csv\` is header-only.
- Airflow full-refresh or date-sliced DAG runtime acceptance.
- 100k/1m/5m measured throughput/latency/resource benchmarks or a 5 GiB end-to-end pipeline benchmark.
- Broker/warehouse outage recovery, long-running checkpoint recovery, alert delivery and sustained late-event drills as one acceptance suite.
- AWS deployment, production security review, high availability or production cost sizing.

## 5. Remaining implementation roadmap

### P0 — close the local platform acceptance gaps

- [ ] **Clean-room hybrid acceptance:** create a new Compose project with isolated Kafka, Delta, checkpoint and PostgreSQL state; run source preparation, preflight, the complete hybrid runner and output verification; retain the run ID and report. Do not reset or overwrite the accepted \`sbnext\` data.
- [ ] **Continuous live acceptance:** run the seven-feed producer against isolated topics; bring up Q9/Q10/Q17/Q18 consumers; verify event counts, session/ad/trending/pacing outputs, lag, event-time freshness and a populated metrics sink.
- [ ] **Live fault-path acceptance:** inject duplicates, late events and malformed records; verify DLQ reasons, deterministic recovery, checkpoint restart and sink idempotency.
- [ ] **Metabase finish:** apply/validate \`scripts/refine_metabase_visuals.py\`; configure appropriate chart types, KPI cards, filters, cross-filtering/drill-through and live operations panels; review real rendered dashboards and capture screenshots.
- [ ] **Monitoring close-out:** verify persisted stream metrics and alert rules with a sustained run; remove the redundant shadowed \`close()\` method in \`src/streambharat/monitoring.py\` and retain the callback lifecycle regression test.

### P1 — complete data acceptance and measurable scale

- [ ] **Original dataset:** obtain the external course archive, run preflight and execute the full Q1–Q20 batch/streaming workload; reconcile schemas, counts, keys and business totals.
- [ ] **Reference reconciliation:** populate a trustworthy published-metrics reference if one is supplied; compare finance, royalties, CDN, DQ and dashboard values and record variances.
- [ ] **Performance baselines:** execute repeatable 100k, 1m and 5m event profiles (plus the optional 5 GiB source generation) and record input/output throughput, p50/p95 latency, Kafka lag, Spark duration, CPU/memory and storage amplification.
- [ ] **Airflow:** run and verify full-refresh and date-sliced DAGs, retries, dependency ordering and idempotent reruns.
- [ ] **Resilience drills:** test broker restart/outage, producer backpressure, PostgreSQL interruption, checkpoint recovery, replay and alert retry.

### P2 — production and deployment hardening

- [ ] Replace development-only credential defaults with managed secrets; review authentication, authorization, TLS, container network exposure and secret handling.
- [ ] Define retention, backup/restore, data lifecycle, observability and disaster-recovery procedures.
- [ ] Design multi-broker Kafka, distributed Spark capacity and high-availability warehouse/BI topology.
- [ ] Complete AWS architecture, IAM, storage/catalog, network and cost sizing only after local acceptance and security gates pass.

## 6. Safe operation and preservation rules

The local stack contains persistent Kafka topics/offsets, Delta tables, checkpoints and PostgreSQL volumes.

- Do not run \`docker compose down -v\`, \`docker volume prune\` or \`docker system prune --volumes\` as routine cleanup.
- Do not replay the accepted integration source into the same persistent state and call it a clean rerun.
- Use a new Compose project name, topic namespace, Delta root, checkpoint root and database/volume set for clean-room acceptance.
- Preserve \`data/hybrid/integration\` and existing run evidence until a replacement acceptance is independently verified.
- Keep the archived legacy repository and local recovery backups separate from the canonical repository.
- Never commit \`.env\`, credentials, raw datasets, generated Delta tables, checkpoints or local runtime logs.

## 7. Completion criteria

The project can be described as **locally batch-accepted** for the recorded synthetic Hybrid Data Lab run. It should only be described as **live end-to-end accepted** after the continuous producer, processors, metrics, PostgreSQL/Metabase updates and fault/restart scenarios pass together on an isolated environment. It should only be described as **full workbook accepted** after the supplied course dataset and every required Q1–Q20 output are reconciled. Production readiness requires the P2 security, resilience, capacity and deployment gates as well.
