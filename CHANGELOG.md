# Changelog

This changelog records repository-level milestones. It is not a claim that every listed module has passed full-course-data acceptance.

## Unreleased — repository presentation and onboarding

- Reworked the README into a project showcase with business outcomes, architecture diagrams, verified acceptance snapshot, setup instructions and documentation navigation.
- Added a solution overview mapping business needs to the Q1–Q20 implementation scope.
- Expanded contributor guidance and pull-request acceptance checks.
- Clarified the current validation boundary and operational limitations.


## 2026-12-01 — integrated implementation and local runtime hardening

- Merged the evaluator-ready implementation into the canonical \`StreamBharat-Next/main\` branch; removed the merged implementation branch and retained a single canonical branch.
- Added the deterministic seven-feed live producer with configurable rate, duration, seed, dry-run output and controlled disruption profiles.
- Hardened Structured Streaming metrics callback shutdown so in-flight writes drain before listener detachment; added regression coverage and timezone-offset timestamp parsing.
- Improved Metabase bootstrap updates to refresh managed SQL cards in place, retain card IDs and preserve valid dashboard layout; dashboard visual refinement remains a separate acceptance task.
- Passed a local synthetic Hybrid Data Lab integration run covering 34,087 events, 22 Kafka partition reconciliations, 14 required Delta output contracts and 12 PostgreSQL serving tables.
- Rebuilt the isolated eight-service Docker profile with persistent \`unless-stopped\` restart policies and JupyterLab 4.6.6; verified Kafka, PostgreSQL, Spark and workspace dependency consistency.
- Recorded remaining gates for live-stream end-to-end validation, Metabase visual/filter polish, original course-data Q1–Q20 acceptance, benchmarks, Airflow, resilience and cloud deployment.

## 1.0.0 — local Kafka and BI integration baseline

- Integrated the Kafka-based ETL extension with source replay, topic contracts, Bronze/DLQ processing and retained-offset reconciliation.
- Added Silver player/subscription processing and Gold engagement, session, advertising and finance transformations.
- Added PostgreSQL staging/upsert serving and Metabase SQL questions/dashboards.
- Added Docker Compose definitions for the core local stack and optional Airflow orchestration.
- Added a deterministic synthetic demo generator, output verifiers and a local acceptance workflow.

## 0.1.0 — initial project workspace

- Added Workbook 2 project brief, dataset inventory and all 20 question summaries.
- Added six-person question ownership and integration contracts.
- Added Q4, Q17 and Q20 implementation modules, shared Spark helper, orchestration and tests.
- Added supplied file-stream simulator and student-facing workbook/team guide.
- Added Python package configuration and CI workflow.
- Excluded instructor-only materials and raw dataset binaries.
