# Part Two — Solution Design (Cloud-native blueprint)

This section describes how I would solve Part One if not constrained to local development, leveraging managed cloud services for scalability, reliability, and operational simplicity.

## 🎯 Goals recap

- Raw, low-cost, long-term storage of IoT events.
- Near real-time analytics for BI on historical data up to "now".
- Resampling to 1-minute means (or similar derived views).
- Data quality and observability baked in.
- Simple consumption by analytics teams and downstream customers.

## High-level architecture

```
IoT Devices
   │
   ▼
Managed MQTT/Ingress  ──►  Streaming Bus (e.g., AWS MSK / Kinesis / Pub/Sub)
                                │
                                ├──► Stream processing (Flink / Spark Structured Streaming)
                                │        ├─ Validate & enrich
                                │        ├─ Write RAW to Data Lake (S3/ADLS/GCS) as NDJSON/Parquet
                                │        └─ Write curated tables to Warehouse (Athena/BigQuery/Snowflake/Redshift)
                                │
                                └──► DLQ (bad data) + Alerts
                                                            
Data Lake (S3/ADLS/GCS)  ◄─────┘
   │          │
   │          └── Lifecycle policies (tiering, retention)
   │
   ├── "RAW" zone: partitioned by date/sensor_id
   ├── "BRONZE/SILVER" zones: cleaned + schema-aligned
   └── "GOLD" zone: business-ready, aggregated (e.g., 1-minute means)

Warehouse (Athena/BigQuery/Snowflake/Redshift)
   │
   ├── External tables over lake (Parquet)
   ├── Materialized views for 1-min resampling
   └── Semantic layer / data marts

BI & Serving
   ├── Metabase / Looker / Power BI / Tableau
   ├── Customer-facing APIs (REST/GraphQL) via API Gateway + Lambda/Cloud Run
   └── Data products (datasets, exports)

Observability & Quality
   ├── Centralized logs/metrics/traces (CloudWatch/Stackdriver/Datadog)
   ├── Data quality checks (Great Expectations / Deequ)
   ├── Lineage & catalog (Unity Catalog / Data Catalog / Glue)
   └── Alerts (PagerDuty/Slack)
```

## Technologies & services (one possible AWS-centric pick)

### Ingestion

- **MQTT entrypoint** (managed broker or edge gateway).
- **Streaming bus:** Amazon Kinesis (or MSK Kafka) for scalable, durable ingestion.

### Processing

- **Amazon Managed Service for Apache Flink** (Flink) or **Spark Structured Streaming** on EMR / Dataproc for stateful streaming:
  - Validate schemas, add metadata (ingest_ts, source), handle late events, route bad events to DLQ.

### Storage (Data Lake)

- **Amazon S3** with lifecycle policies (standard → infrequent access → glacier).
- **RAW zone** (NDJSON or Parquet), **BRONZE/SILVER/GOLD zones** in Parquet with partitioning (dt, sensor_id).

### Query serving

- **Athena/Glue** (serverless SQL over S3) with external tables on Parquet.
- Optional: **Redshift Serverless** or **Snowflake** for low-latency warehouse workloads.
- Materialized views / scheduled compactions (e.g., 1-min means in GOLD).

### Orchestration

- **Airflow (MWAA)** or **Dagster / Prefect** to coordinate batch jobs, refreshes, compactions, and backfills.

### BI

- **Metabase** (self-hosted on ECS/EKS) or **QuickSight/Looker/Tableau** managed; connect to Athena/Redshift.

### Data catalog & governance

- **Glue Data Catalog/Atlas/Unity Catalog**, with table schemas, tags, ownership, PII flags, and lineage.

### Observability

- **CloudWatch** (logs/metrics), **Datadog/Grafana** for dashboards, **OpenTelemetry** for traces.
- **Great Expectations** (DQ) embedded in streaming/batch to validate distributions, nulls, schema drift.
- **Slack/PagerDuty** alerts for data incidents (e.g., sensor silent, schema mismatch).

### Access & APIs

- **API Gateway + Lambda** (serverless) for customer data APIs (REST/GraphQL).
- Fine-grained **IAM** / row-level policies for multi-tenant access.

### Security

- VPC-isolated services, **TLS in transit**, **SSE-S3 / SSE-KMS** at rest; **Secrets Manager** for creds.

## Deployment approach

- **IaC (Terraform/CDK)** for everything: Kinesis, S3 buckets/policies, Glue catalog, Flink apps, Athena workgroups, Redshift, MWAA, IAM roles/policies, API Gateway, Lambda, VPC, SGs.
- **CI/CD pipelines** (GitHub Actions) per component:
  - Build & test collector/processors; deploy with blue-green or canary.
  - Enforce code owners, PR templates, schema reviews.

## Monitoring the pipelines

- **Ingestion lag** (Kinesis shard metrics), throughput, error rates.
- **Flink/Spark metrics:** checkpointing time, backpressure, operator latency.
- **Lake/warehouse:** partition freshness (SLOs), table size, skewness, failed queries.
- **Airflow/Dagster:** DAG SLAs, run success rates, retries.
- **Alerting** on thresholds & anomalies (e.g., no events from a sensor > N minutes, spike in DLQ).

## Data quality strategy

- **Contracted schema** (Avro/Protobuf/JSON schema) versioned; reject or quarantine unknown fields.
- **Great Expectations suites:**
  - Expect non-null sensor_id / dt.
  - Expect value within sensor range (from registry).
  - Expect event rate per sensor above a daily baseline (drift detection).
- **DQ runs** at ingestion (fast checks) and curation (deeper checks).
- **Lineage** to trace errors back to sources; DQ dashboards + incident playbooks.

## Consumer communication

- **Data Catalog/Portal** exposing datasets, schemas, freshness, owners, SLAs, sample queries.
- **Docs** with "getting started" notebooks (Athena/Redshift/BigQuery).
- **Access patterns:**
  - SQL (Athena/warehouse) for analysts.
  - Managed APIs (REST/GraphQL) for apps/integrations.
  - Scheduled S3 exports (Parquet/CSV) to customer buckets if needed.
- **Support:** a dedicated Slack channel, on-call rotation, and status page for data products.

## Why this design?

- **Scalable & cost-effective:** decoupled streaming + lakehouse keeps storage cheap and query flexible.
- **Low ops burden:** managed streaming, serverless SQL, and IaC reduce toil.
- **Observability first:** metrics + DQ + lineage prevent "trust" issues with downstream users.
- **Polyglot consumption:** BI tools, SQL, APIs, and files—each consumer gets the shape they need.

## Minimal variant (budget-friendly)

- **Ingestion:** MQTT → Kafka on MSK Serverless (or Kinesis).
- **Processing:** Lambda stream processors (for light transforms) + AWS Glue Jobs for batch compactions.
- **Storage/Serving:** S3 + Athena only (skip a dedicated warehouse initially).
- **BI:** QuickSight Standard or Metabase on ECS.
- **DQ:** Great Expectations in Glue Jobs.
