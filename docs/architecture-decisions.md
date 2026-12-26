# Architecture decision records

These decisions apply to the local BankStream portfolio demo. The source data and scenario labels are synthetic.

## ADR 001 — Kafka for event transport

**Context.** Producers and consumers need to run independently and replay events.

**Decision.** Publish transaction events to Kafka. Spark and the risk worker consume the stream separately.

**Consequences.** Consumer offsets support replay and recovery. Delivery can repeat, so downstream processing must deduplicate by transaction ID. A single local broker has no high-availability guarantee.

## ADR 002 — Spark for streaming and batch

**Context.** The pipeline needs validation during ingestion and repeatable transformations for analytical tables.

**Decision.** Use Spark Structured Streaming to write Bronze Parquet and a separate Spark batch job to build Silver and Gold. Airflow schedules the batch.

**Consequences.** Streaming and batch share Spark tooling. JVM startup and connector downloads add local overhead. Small datasets could be handled by a simpler Python job.

## ADR 003 — Iceberg on object storage

**Context.** Analytics and model training need curated tables with durable metadata.

**Decision.** Store Iceberg data files in MinIO and keep the JDBC catalog in PostgreSQL. Use Silver for individual transactions and Gold for grouped summaries.

**Consequences.** Tables support snapshots and SQL access through Trino. The catalog and object store both need persistent storage and coordinated recovery.

## ADR 004 — Trino for SQL access

**Context.** The console, BI tools and model training need a common SQL interface to Iceberg.

**Decision.** Query Iceberg through Trino. BankStream Console uses the API for its application views. Superset remains an optional BI workspace.

**Consequences.** SQL consumers share one query engine. Trino adds another service and queries compete for its resources. A smaller local-only project could query Parquet directly with DuckDB.

## ADR 005 — Separate model serving and operations

**Context.** The demo needs reproducible model runs, scoring and service monitoring.

**Decision.** Track training in MLflow, serve scores through FastAPI and expose metrics to Prometheus. Use Grafana optionally for operations dashboards.

**Consequences.** Model artifacts and runtime telemetry can be inspected independently. The synthetic labels do not establish real-world fraud performance. Local review storage and credentials need redesign before production use.
