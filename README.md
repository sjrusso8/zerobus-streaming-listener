# Streaming Query Metrics → Delta via Databricks Zerobus

Capture Spark **Structured Streaming** query metrics with a `StreamingQueryListener` and
stream them straight into a **Delta table in Unity Catalog** using
**[Databricks Zerobus](https://docs.databricks.com/aws/ingestion/zerobus-ingest)**

## Why do this?

The [Databricks docs](https://docs.databricks.com/aws/en/structured-streaming/stream-monitoring#push-structured-streaming-metrics-to-external-services)
show how to push `StreamingQueryListener` metrics to **external** services (e.g. Kafka) for
alerting and dashboards. That works, but it means standing up and securing infrastructure
*outside* the platform your data already lives in.

This pattern keeps everything **inside Databricks**: the listener writes to a Delta table
in Unity Catalog via Zerobus. You get the same alerting/dashboarding, plus:

- **No external infra** — no Kafka/Prometheus to run, secure, or pay for.
- **UC-native** — metrics are a governed Delta table: SQL, AI/BI dashboards, lineage, ACLs.
- **Schema-stable** — open-ended progress payloads land in `VARIANT`, so the table never
  needs migrating as they evolve.
- **Low listener overhead** — the listener just hands JSON to a Zerobus sink (the docs warn
  that heavy listener logic slows queries).

## The core pattern (reusable)

Create the target table once (DDL lives in `streaming_listener.schema`):

```python
from streaming_listener.schema import create_table_ddl

spark.sql(create_table_ddl("<catalog>.<schema>.query_metrics"))
```

Then register one listener in your Spark session; every streaming query it runs writes its
metrics to that Delta table:

```python
from streaming_listener import ZerobusConfig, ZerobusStreamingQueryListener

config = ZerobusConfig(
    server_endpoint="https://<workspace-id>.zerobus.<region>.cloud.databricks.com",
    workspace_url="https://<deployment>.cloud.databricks.com",
    table_name="<catalog>.<schema>.query_metrics",
    client_id="<service-principal-client-id>",
    client_secret="<service-principal-client-secret>",
)
# or: ZerobusConfig.from_env(table_name="...")  # reads ZEROBUS_* env vars / secrets

listener = ZerobusStreamingQueryListener(config)
spark.streams.addListener(listener)

queries = [...]  # start your streams; every query's events go to the metrics table

# Before the driver exits: listener callbacks are async, so wait for each query's
# terminated event to be delivered, then unregister and flush/close the sink.
# Do this in a `finally` so a failed query's error event is still written.
try:
    for q in queries:
        q.awaitTermination()
finally:
    listener.wait_until_drained(queries)
    spark.streams.removeListener(listener)
    listener.close()
```

The service principal needs `USE CATALOG`, `USE SCHEMA`, and `MODIFY, SELECT` on the
metrics table (see `notebooks/setup_resources.py`).

### Failure behavior

Metrics are best-effort and never break the streaming query:

- Records are serialized with `allow_nan=False`. NaN/Infinity values are converted to
  `null` everywhere, including fields nested in the `VARIANT` payloads. Spark reports
  rows-per-second as Infinity/NaN for zero-duration batches, and Zerobus rejects that JSON.
- If an ingest fails, the sink recreates the Zerobus stream once (carrying over
  unacknowledged records) and retries. If the stream can't be opened (for example bad
  credentials or missing grants), the sink logs the error and drops records for
  `ZerobusConfig.reconnect_backoff_s` seconds (default 30) instead of retrying on every
  event and stalling Spark's single-threaded listener bus.
- `close()` flushes, then closes, and never raises. Records that arrive after close are dropped.

### Metrics table schema

Typed columns for common KPIs; `VARIANT` for the columns with varying complex fields.

| Column | Type | Notes |
|--------|------|-------|
| `event_type` | STRING | `started` / `progress` / `idle` / `terminated` |
| `query_id`, `run_id`, `query_name` | STRING | Identity |
| `event_timestamp` | STRING | ISO-8601 from Spark |
| `batch_id`, `batch_duration_ms`, `num_input_rows` | BIGINT | Per-batch KPIs |
| `input_rows_per_second`, `processed_rows_per_second` | DOUBLE | Throughput |
| `duration_ms`, `event_time`, `state_operators`, `sources`, `sink`, `observed_metrics` | **VARIANT** | JSON payloads (per-phase timings, event-time/watermark, stateful-operator metrics, source/sink progress, custom `df.observe`) |
| `error_message`, `error_class` | STRING | Terminated events |

Zerobus maps Delta `VARIANT` to a JSON string on the wire, so the listener sends these
fields as JSON with `RecordType.JSON` (no proto-compile step).

## Repo Layout

| Path | What it is |
|------|-----------|
| `src/streaming_listener/` | **Core reusable pattern** — the listener, Zerobus sink, config, and metrics-table schema. Packaged as a wheel (build standalone with `uv build --wheel`). |
| `tests/` | Unit tests for the listener and sink (fake sink / fake SDK, no cluster needed). |
| `notebooks/` | Runnable IoT example: `setup_resources.py`, `generate_data.py`, `pipeline.py`. |
| `dashboard/` | AI/BI (Lakeview) dashboard over the metrics table. |
| `resources/` | Bundle resources: the streaming job (`streaming.job.yml`) and the dashboard + SQL warehouse (`dashboard.yml`). |
| `databricks.yml` | Databricks Asset Bundle: variables, the listener wheel artifact, and the dev target. |
| `BUG_LIST.md` | Defects found getting metrics to land, and their fixes. |

## Run the example (Databricks Asset Bundle)

The bundle builds the wheel, deploys the 3-task job, the dashboard, and a small
serverless SQL warehouse for the dashboard, then runs the job:

```bash
# 1. Put the service-principal OAuth secret in a scope (once):
databricks secrets create-scope zerobus
databricks secrets put-secret zerobus client_secret

# 2. Point the bundle at your workspace: override the databricks.yml variables
#    (catalog, zerobus_server_endpoint, zerobus_workspace_url, zerobus_client_id, ...)
#    with --var or a target `variables:` block, then:
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run streaming_query_monitor -t dev
```

The job runs `setup → generate → pipeline` on a single-node **classic** cluster
(the Zerobus SDK can't install on serverless). `setup` creates the schema, volume, and
metrics table, and grants the service principal access to the table. `generate` lands
`num_batches` batches of fake telemetry. `pipeline` registers the listener and processes
the batches, and the listener sends query metrics to `<catalog>.<schema>.query_metrics`
via Zerobus. The dashboard reads that table, using the bundle's `catalog`/`schema` through
`dataset_catalog` / `dataset_schema`.

The aggregation stream attaches a `df.observe("iot_metrics", ...)` (see
`with_iot_observation` in `notebooks/pipeline.py`) with data-quality metrics and value
aggregates. These land in `observed_metrics`, keyed by alias (e.g.
`observed_metrics:iot_metrics:row_count`).

Config flows from bundle **variables** to job **parameters** to notebook **widgets**,
so you don't edit anything inside the notebooks. The client secret is never a
parameter. The notebook reads it at runtime from the `zerobus` secret scope.

## Tooling

- **uv** for Python: `uv build --wheel`, `uv run --group dev pytest`.
- **ruff** for lint/format: `uvx ruff format . && uvx ruff check .`.
- **basedpyright** for types: `uvx basedpyright` (checks `src` and `tests`).
