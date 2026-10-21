# Databricks notebook source

# MAGIC %md
# MAGIC # Setup resources
# MAGIC
# MAGIC Create the catalog schema, landing volume, and Zerobus metrics table, and
# MAGIC grant the Zerobus service principal write access to the metrics table.
# MAGIC
# MAGIC Run once before the pipeline. Idempotent: uses IF NOT EXISTS throughout.
# MAGIC The metrics-table DDL comes from the core package so the schema stays in one
# MAGIC place.

# COMMAND ----------

from pyspark.sql import SparkSession

# streaming_listener is installed on the cluster as a wheel library by the
# bundle, so it imports directly (no sys.path hacking).
from streaming_listener.schema import create_table_ddl

# COMMAND ----------

# Config arrives as job parameters (widgets). The defaults let the notebook run
# interactively outside the bundle too.
dbutils.widgets.text("catalog", "main")
dbutils.widgets.text("schema", "streaming_monitor")
dbutils.widgets.text("volume", "raw_landing")
dbutils.widgets.text("zerobus_client_id", "")

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
VOLUME = dbutils.widgets.get("volume")
CLIENT_ID = dbutils.widgets.get("zerobus_client_id")
METRICS_TABLE = f"{CATALOG}.{SCHEMA}.query_metrics"

# COMMAND ----------

spark = SparkSession.builder.getOrCreate()

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.{VOLUME}")
spark.sql(create_table_ddl(METRICS_TABLE))

print(f"Ensured schema {CATALOG}.{SCHEMA}, volume {VOLUME}, table {METRICS_TABLE}")

# COMMAND ----------

# Grant the service principal the permissions Zerobus needs on the target table.
# Without these the listener's stream fails to open and no metrics land.
if CLIENT_ID:
    spark.sql(f"GRANT USE CATALOG ON CATALOG {CATALOG} TO `{CLIENT_ID}`")
    spark.sql(f"GRANT USE SCHEMA ON SCHEMA {CATALOG}.{SCHEMA} TO `{CLIENT_ID}`")
    spark.sql(f"GRANT MODIFY, SELECT ON TABLE {METRICS_TABLE} TO `{CLIENT_ID}`")
    print(f"Granted {CLIENT_ID} write access to {METRICS_TABLE}")
else:
    print("zerobus_client_id not set; skipping grants")
