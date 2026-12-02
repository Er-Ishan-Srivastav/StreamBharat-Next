# StreamBharat-Next
### OTT data engineering · Kafka · Spark · Delta Lake · PostgreSQL · Metabase

[![Python tests](https://github.com/Er-Ishan-Srivastav/StreamBharat-Next/actions/workflows/tests.yml/badge.svg?branch=main)](https://github.com/Er-Ishan-Srivastav/StreamBharat-Next/actions/workflows/tests.yml)
[![Kafka ETL validation](https://github.com/Er-Ishan-Srivastav/StreamBharat-Next/actions/workflows/streambharat-kafka-etl.yml/badge.svg?branch=main)](https://github.com/Er-Ishan-Srivastav/StreamBharat-Next/actions/workflows/streambharat-kafka-etl.yml)
![Python 3.10–3.11](https://img.shields.io/badge/Python-3.10%20%E2%80%93%203.11-3776AB?logo=python&logoColor=white)
![Apache Spark 3.5.3](https://img.shields.io/badge/Apache%20Spark-3.5.3-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake 3.2.1](https://img.shields.io/badge/Delta%20Lake-3.2.1-00A1E0)
![Apache Kafka 3.8](https://img.shields.io/badge/Apache%20Kafka-3.8-231F20?logo=apachekafka&logoColor=white)
![PostgreSQL 16](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)

**StreamBharat-Next is a local OTT analytics and data-engineering platform.** It ingests heterogeneous playback, subscriber, settlement, search, rating, advertising and CDN data; validates and transforms it through a Bronze/Silver/Gold lakehouse; publishes analytical serving tables to PostgreSQL; and exposes business and operational questions through Metabase.

> **Current status (2 December 2026):** the synthetic batch + BI path has a separate accepted Phase 1 run (1,067 events, 22/22 partition reconciliation, 13 Delta outputs, 12 PostgreSQL serving tables, 23 SQL questions and 3 dashboards verified). The earlier 34,087-event integration run remains a separate accepted baseline. Phase 2 live producer/chaos execution has succeeded with zero delivery errors, but end-to-end live acceptance is still open: the checkpoint-resumed pipeline did not register all 21 queries healthy within the 90-second gate. The original course-data Q1–Q20 run, BI interaction polish, benchmarks, resilience and production deployment remain pending. See the [2 December implementation ledger](docs/implementation-ledger-2026-12-02.md) and [next-model handoff prompt](docs/super-model-handoff-prompt-2026-12-02.md).

![StreamBharat platform architecture](docs/assets/streambharat-platform.svg)

---

## What the platform is designed to answer

- What are viewers watching, and how much content do they complete?
- Which titles, languages, regions and search terms are performing well?
- Which subscription events reconcile to successful payment settlements?
- Are ad breaks filled and impressions delivered within campaign limits?
- How should subscription revenue be reconciled and allocated to content partners?
- Which CDN routes drive egress and cost?
- Can invalid events, late arrivals, duplicate events and source-to-lakehouse gaps be detected instead of silently lost?

The project has two related tracks:

1. **Workbook analytics:** the original Q1–Q20 PySpark/Delta Lake implementation and associated batch/streaming modules. The original course dataset is external and is not included in Git.
2. **Hybrid Data Lab and Kafka integration:** a reproducible source factory combining public catalogue metadata where available with explicitly synthetic OTT activity, then processing seven Kafka feeds through Delta Lake and PostgreSQL.

Synthetic user, playback, subscription, settlement, advertising and CDN data are scenario data. They are not real customer events and are not claimed to reproduce the missing course archive.

## Implemented and verified

| Capability | Implemented | Evidence and current boundary |
|---|---|---|
| Hybrid data factory | Synthetic catalogue/activity factory, source manifest/checksums, preflight, optional Wikidata catalogue and Wikimedia pageview sidecar | Source preparation and the 34,087-event integration dataset passed local preflight. Public pageviews are a separate sampling signal, not OTT viewing metrics. |
| Seven-feed Kafka contracts | Player, subscription, settlement, search, ratings, ad-break and impression feeds | All seven feeds were replayed in the accepted batch run. |
| Bronze and DLQ | Append-only Bronze ingestion, validation/routing and offset reconciliation | Bronze counts matched source counts; a prior compact demo also exercised two invalid records through the DLQ. |
| Silver and Gold | Player-event cleaning/device-clock handling, subscription SCD2, engagement, sessions, drop-off, ad delivery/campaign, finance/royalties and CDN analytics | Required Delta contracts and PostgreSQL serving outputs were verified for the integration run. |
| PostgreSQL serving | Staging/upsert publishing and dashboard-ready tables/views | 12 serving tables were populated and verified. |
| Metabase bootstrap | Three dashboard definitions and 20 saved SQL questions; bootstrap refreshes managed SQL cards and uses a bounded 24-column layout | The 20 warehouse questions executed successfully in the prior local BI verification. Cards still default to tables; visual refinement and interactive filters need a separate UI acceptance. |
| Live feed generator | Deterministic seven-feed synthetic producer with configurable rate, duration, seed, dry-run JSONL output and optional disruption injection | Producer contract tests are included. Publishing continuously through the full stream-processing and BI path has not yet been accepted end-to-end. |
| Streaming metrics lifecycle | Callback tracking/drain, listener detachment and timezone-aware timestamp parsing | Regression tests cover listener shutdown behaviour. A populated live metrics sink and long-running operational acceptance remain outstanding. |
| Local runtime | Docker Compose, Kafka KRaft, Spark master/worker, workspace, PostgreSQL, Metabase and Metabase PostgreSQL | The isolated \`sbnext\` stack was restarted and checked with all eight containers running. |
| CI and tests | Python test workflow and Kafka ETL workflow | 95 local tests passed; both GitHub Actions checks passed for the merged implementation PR. |

### Latest hybrid batch acceptance

The integration source set was generated for **1–10 November 2026** using synthetic activity and a fixed seed. The run processed the following seven source feeds:

| Feed | Source / Bronze records |
|---|---:|
| Player events | 29,149 |
| Subscription events | 500 |
| Billing settlements | 326 |
| App search | 979 |
| App ratings | 1,347 |
| Ad breaks | 996 |
| Ad impressions | 790 |
| **Total** | **34,087** |

Acceptance evidence:

- **34,087 / 34,087** source records reconciled to Bronze.
- **22 / 22** Kafka topic partitions reconciled, with zero count delta.
- **14** required Delta output contracts passed.
- **12** PostgreSQL serving tables were populated and verified.
- Representative Gold outputs included 3,351 daily watch-time rows, 3,333 viewing sessions, 1,261 content-drop-off rows, 996 ad-delivery rows, 326 revenue-reconciliation rows, 8 quarterly royalty rows and 156 CDN daily aggregates.
- The CDN branch processed 25,816 request records and produced 8,904 hourly aggregates.
- The integration input contained no invalid rows, so a populated DLQ Delta output is not claimed for this particular run.
- \`published_metrics.csv\` is intentionally header-only; no authentic external board/published-metric baseline was available for variance reconciliation.

These figures describe a **local synthetic integration acceptance**, not a run on the original course dataset, real OTT traffic or a production deployment. Full source counts, run boundaries and remaining validation gates are recorded in the [implementation baseline](docs/implementation-baseline-2026-12-01.md).

## Architecture

\`\`\`mermaid
flowchart LR
    F[Seven synthetic/source feeds] --> K[Kafka topics]
    K --> B[Bronze ingestion]
    K --> D[Validation and DLQ]
    B --> S[Silver conformance]
    S --> G[Gold analytics]
    G --> P[(PostgreSQL ottdw)]
    P --> M[Metabase]
    H[Hybrid Data Factory] --> F
    L[Live seven-feed producer] --> K
    Q[Structured Streaming jobs] --> S
    Q --> G
\`\`\`

The architecture contains both finite batch and continuous-streaming components. A producer or stream job existing in the repository does not, by itself, establish a complete live end-to-end deployment. The [Kafka platform architecture](docs/architecture-kafka-platform.md) and [Hybrid Data Lab guide](docs/hybrid-data-lab.md) describe the data contracts and execution boundaries.

## Local development — validated Docker profile

The currently validated isolated local topology is \`docker-compose.rebuild.yml\`, using Compose project name \`sbnext\`. It is deliberately distinct from the older \`docker-compose.kafka.yml\` profile used by some legacy helper scripts. Do not mix the two profiles' project names, ports or persistent volumes.

### Start the stack

\`\`\`bash
git clone https://github.com/Er-Ishan-Srivastav/StreamBharat-Next.git
cd StreamBharat-Next

[ -f .env ] || cp .env.example .env
# Edit .env and replace development-only credentials.

docker compose -p sbnext -f docker-compose.rebuild.yml config --quiet
docker compose -p sbnext -f docker-compose.rebuild.yml up -d --build
docker compose -p sbnext -f docker-compose.rebuild.yml ps
\`\`\`

### Service endpoints

| Service | Local address | Purpose |
|---|---|---|
| Kafka broker | \`localhost:9092\` | Event transport |
| Kafka UI | [localhost:8080](http://localhost:8080) | Topic and message inspection |
| Metabase | [localhost:3000](http://localhost:3000) | Dashboards and saved questions |
| Spark master UI | [localhost:8082](http://localhost:8082) | Master and worker status |
| Spark worker UI | [localhost:8083](http://localhost:8083) | Worker resources |
| Spark application UI | [localhost:4040](http://localhost:4040) | Active application details |
| JupyterLab | [localhost:8888](http://localhost:8888) | Interactive workspace |
| PostgreSQL | \`localhost:5433\` | Database \`ottdw\`, schema \`ottdw\` |

The validated image uses Spark 3.5.3 and JupyterLab 4.6.6. The workspace's HTTPX version is 0.29.0 and \`python3 -m pip check\` passed. All eight services have \`restart: unless-stopped\` in the Compose definition. Kafka, PostgreSQL and Metabase state is held in named volumes.

### Validate the environment

\`\`\`bash
# Run the test suite inside the project workspace.
docker compose -p sbnext -f docker-compose.rebuild.yml exec -T workspace \
  python3 -m pytest -q

# Confirm the Spark master and registered worker.
curl -fsS http://localhost:8082/json/

# Inspect service status.
docker compose -p sbnext -f docker-compose.rebuild.yml ps

# Stop services without deleting their persistent volumes.
docker compose -p sbnext -f docker-compose.rebuild.yml stop
\`\`\`

For a new integration acceptance, prepare a new dataset output directory and use an isolated Kafka/Delta/checkpoint/PostgreSQL state. Do not replay the same source date into the already-populated \`sbnext\` volumes as though it were a fresh run.

## Run the Hybrid Data Lab

Read [docs/hybrid-data-lab.md](docs/hybrid-data-lab.md) before generating data. A small synthetic source set can be prepared from the workspace:

\`\`\`bash
docker compose -p sbnext -f docker-compose.rebuild.yml exec workspace \
  bash scripts/prepare_hybrid_dataset.sh \
    --catalog-mode synthetic \
    --output data/hybrid/acceptance \
    --start-date 2026-11-01 \
    --days 2 \
    --users 50 \
    --catalog-size 50 \
    --seed 42
\`\`\`

After preflight, run the hybrid pipeline against a deliberately isolated environment. The accepted 34,087-event integration run used \`data/hybrid/integration\` and a fixed seed; its persistent Kafka offsets, Delta tables and PostgreSQL state must be preserved unless a deliberate reset/backup plan is in place.

## Repository map

\`\`\`text
StreamBharat-Next/
├── README.md
├── pyproject.toml
├── Dockerfile.spark
├── docker-compose.kafka.yml
├── docker-compose.rebuild.yml
├── docker-compose.airflow.yml
├── src/streambharat/       # Workbook analytics, Kafka ETL and streaming modules
├── producers/              # Replay and live seven-feed producers
├── dags/                   # Optional Airflow DAGs
├── sql/                    # Warehouse DDL and serving views
├── config/                 # Spark, Kafka, quality and dashboard configuration
├── scripts/                # Data generation, pipeline, bootstrap and verification
├── tests/                  # Unit and contract tests
└── docs/                   # Architecture, runbooks, status and delivery plan
\`\`\`

## Remaining implementation roadmap

The following work is intentionally **not** described as completed:

1. **Continuous streaming acceptance:** run the seven-feed producer against isolated topics and exercise the Q9/Q10 session/ad streams and Q17/Q18 trending/pacing jobs; verify populated streaming metrics, event freshness, lag, checkpoint recovery and graceful shutdown.
2. **Metabase presentation:** apply and verify \`scripts/refine_metabase_visuals.py\`; move beyond table-first cards; implement usable dashboard filters, cross-filtering/drill-through, clear KPI hierarchy and live operational panels. Capture actual screenshots and verify the cards against non-empty source data.
3. **Clean-room hybrid acceptance:** repeat the end-to-end hybrid pipeline in a fresh Compose project with isolated volumes, topics, Delta paths and checkpoints; retain the preflight, runner and output-verification reports as release evidence.
4. **Original course-data acceptance:** when the external course dataset is available, run its preflight and reconcile the complete Q1–Q20 output schemas, counts, business rules and reference totals. The synthetic Hybrid Data Lab is not a replacement for this dataset.
5. **Performance and capacity:** benchmark 100k, 1m and 5m event profiles (and the documented 5 GiB source profile) with measured throughput, p50/p95 processing latency, Kafka lag, Spark duration, memory, CPU and output size. Source-file generation alone is not a pipeline benchmark.
6. **Resilience and data quality:** test broker interruption/recovery, producer retry, duplicate and late delivery, poison records, checkpoint restart, sink failure, idempotent replay and alert delivery. Reconcile against authentic published metrics when those references exist.
7. **Airflow acceptance:** execute full-refresh and date-sliced DAG runs, validate task retries, idempotency and scheduling. Airflow remains optional and is not part of the currently verified eight-container stack.
8. **Production/cloud readiness:** perform secrets and access-control review, TLS/network design, backup/restore and retention planning, multi-broker/high-availability design, AWS architecture and cost sizing. No production or AWS deployment is claimed.
9. **Code/documentation cleanup:** remove the redundant shadowed \`close()\` definition in \`src/streambharat/monitoring.py\`, then add a focused regression test; keep the two Compose topologies and their ports/volumes clearly separated in operator instructions.

The [current implementation baseline](docs/implementation-baseline-2026-12-01.md) is the authoritative record of completed work, validation evidence and these remaining gates. The older [27 November validation record](docs/project-status-and-validation.md) is retained as historical evidence for the compact 20-user demo.

## Documentation

| Document | Purpose |
|---|---|
| [Implementation baseline and roadmap](docs/implementation-baseline-2026-12-01.md) | Current achievements, local evidence, limitations and prioritized remaining work |
| [Hybrid Data Lab](docs/hybrid-data-lab.md) | Synthetic/public data generation, provenance, preflight and pipeline guide |
| [Solution overview](docs/solution-overview.md) | Business problems, Q1–Q20 mapping and project boundaries |
| [Kafka platform architecture](docs/architecture-kafka-platform.md) | Topics, ingestion, Bronze/DLQ, serving and orchestration |
| [Solution architecture](docs/architecture.md) | Batch, lakehouse and workbook architecture |
| [Data Engineering Field Guide](docs/data-engineering-field-guide.md) | Kafka, Spark, Delta, event-time, lineage and quality concepts |
| [Project status and validation history](docs/project-status-and-validation.md) | Historical 27 November compact-demo evidence |
| [Metabase dashboard specification](docs/dashboards.md) | Dashboard cards, source views and current visualization boundary |
| [Demo runbook](docs/demo-runbook.md) | Compact synthetic demo and safe rerun notes |
| [Question register](docs/questions-and-ownership.md) | Q1–Q20 scope, ownership and dependencies |
| [Airflow guide](dags/README.md) | Optional DAG execution |
| [AWS deployment plan](docs/aws-deployment-plan.md) | Deferred cloud design and deployment gates |

---

**Engineering principle:** preserve the event, validate the contract, reconcile the output, then expose the metric. A feature is complete only when its runtime evidence is recorded.
