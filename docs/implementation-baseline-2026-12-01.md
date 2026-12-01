# StreamBharat-Next — Forensic baseline and implementation status

**Audit date:** 2026-12-01  
**Implementation branch:** `implementation/evaluator-ready-platform`  
**Protected baseline:** `main` at `70b6916b09742f845adb4efcafaa5b525a01272b`

## Repository selection

- Target: [StreamBharat-Next](https://github.com/Er-Ishan-Srivastav/StreamBharat-Next)
- Explicitly out of scope: [StreamBharat](https://github.com/Er-Ishan-Srivastav/StreamBharat)
- Default branch: `main`; a dedicated implementation branch was created from the observed main SHA.
- No existing branch was rewritten. No push to `main` and no merge were performed.

## Snapshot comparison

The supplied `StreamBharat-Next.zip` is a local working-tree snapshot based on the same mainline commit, not a clean export. Its embedded Git metadata reports 150 modified tracked files and three untracked paths. Most of the tracked diff is CRLF/LF churn; substantive deltas include a streaming-monitor callback lifecycle fix, timezone-offset parsing additions, and a Metabase visual-refinement script. The snapshot also contains generated Delta/log artifacts and Python bytecode, which must not be committed.

The uploaded snapshot includes `docker-compose.rebuild.yml`; the remote `main` tree does not. The snapshot's `docker-compose.kafka.yml` is byte-equivalent to the mainline file after ignoring line-ending changes. The rebuild Compose file has a different network name and host port mapping and must be treated as a separate local topology, not blindly merged into the canonical stack.

## Protected acceptance evidence from the supplied snapshot

Source report: `logs/hybrid_runs/20261201T044523Z/end-to-end-acceptance.json`

- Status: `passed`, checked at `2026-12-01T07:16:23Z`.
- Seven feeds: player 29,149; subscription 500; settlement 326; search 979; ratings 1,347; ad breaks 996; ad impressions 790.
- Total: **34,087 source events**.
- Kafka partition reconciliation: **22**.
- PostgreSQL serving outputs: **12** populated tables.
- Failures reported: none.

Source preflight confirms `data/hybrid/integration` is synthetic and passed its source checks. `published_metrics.csv` is intentionally header-only; there is no authentic published-metric baseline.

These results are historical evidence supplied with the local snapshot. They are not a live verification of the GitHub-hosted branch or the currently running Docker environment.

## Initial implementation finding

The snapshot adds a callback lifecycle guard to `StreamingMetricsListener`: callbacks already in progress are drained before the listener is detached and Spark stops. The bronze, DLQ, session, ad-matching and Kafka streaming jobs use the detach helper. The DLQ timestamp parser accepts ISO timestamps carrying timezone offsets with colon and compact offset forms.

Syntax compilation passed for these six changed Python modules. Host pytest collection could not run because this execution environment has no PySpark installation (`ModuleNotFoundError: pyspark`). No Spark/Kafka/Delta/Metabase service was available to execute the integration acceptance here.

## Implementation gates

1. Port and test only intentional changes from the supplied working tree; exclude generated artifacts and line-ending-only churn.
2. Complete a seven-feed live producer and continuous pipeline on isolated topics, Delta paths and checkpoints.
3. Persist real operational metrics and verify the full live path.
4. Repair Metabase upsert/bootstrap semantics, chart settings, layout and functional filters against Metabase 0.64.1.
5. Add reproducible 100k/1m/5m benchmark profiles with actual execution measurements.
6. Run regression and live acceptance on the user's Docker Desktop environment; capture actual screenshots and metrics.
7. Document limitations and prepare a release candidate. No merge or push to `main` without separate authorization.

## Preservation constraints

Do not delete or overwrite `data/hybrid/integration`, accepted Delta tables, Kafka/PostgreSQL volumes, or streaming checkpoints. Do not reset Kafka offsets, prune Docker volumes, or run the full accepted pipeline as a demonstration retry. Keep the legacy repository untouched.
