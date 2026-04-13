# Databricks notebook source

# COMMAND ----------
# MAGIC %md
# MAGIC # Notebook 01 — Bronze Ingestion: Mortgage Applications
# MAGIC
# MAGIC **Layer:** Bronze (Raw)
# MAGIC **Source:** Azure Event Hub Capture → ADLS Gen2 (Auto Loader) *or* direct Kafka/Event Hub topic
# MAGIC **Target tables:**
# MAGIC - `bronze.mortgage_applications`           — valid raw records
# MAGIC - `bronze.mortgage_applications_quarantine` — invalid / malformed records
# MAGIC
# MAGIC **Streaming trigger:** `availableNow` (for scheduled batch-style), or `continuous` / `processingTime`
# MAGIC
# MAGIC **System columns added:**
# MAGIC | Column | Description |
# MAGIC |--------|-------------|
# MAGIC | `_ingestion_timestamp` | UTC wall-clock when the record entered this pipeline |
# MAGIC | `_source_topic` | Kafka/Event Hub topic name |
# MAGIC | `_kafka_offset` | Kafka partition offset (−1 for file-based Auto Loader) |
# MAGIC | `ingestion_date` | Partition key derived from `submission_timestamp` |
# MAGIC
# MAGIC **Quarantine filter:** `application_id IS NULL` OR `ssn_hash IS NULL` OR `income <= 0 OR income IS NULL`
# MAGIC
# MAGIC **Change Data Feed:** Enabled via `delta.enableChangeDataFeed = true`

# COMMAND ----------
# MAGIC %md
# MAGIC ## Parameters

# COMMAND ----------

dbutils.widgets.text("source_path",
                     "/mnt/datalake/landing/mortgage-applications/",
                     "Source Path (ADLS Gen2 — Event Hub Capture)")
dbutils.widgets.text("checkpoint_path",
                     "/mnt/datalake/checkpoints/bronze/mortgage_applications/",
                     "Checkpoint Path")
dbutils.widgets.text("schema_location",
                     "/mnt/datalake/schema_location/bronze/mortgage_applications/",
                     "Auto Loader Schema Location")
dbutils.widgets.text("bronze_database", "bronze", "Bronze Database Name")
dbutils.widgets.text("kafka_topic", "mortgage-applications", "Source Topic Name")
dbutils.widgets.text("trigger_mode", "availableNow",
                     "Trigger Mode: availableNow | continuous | processingTime=60 seconds")
dbutils.widgets.text("max_files_per_trigger", "1000", "Max Files Per Trigger")

source_path            = dbutils.widgets.get("source_path")
checkpoint_path        = dbutils.widgets.get("checkpoint_path")
schema_location        = dbutils.widgets.get("schema_location")
bronze_database        = dbutils.widgets.get("bronze_database")
kafka_topic            = dbutils.widgets.get("kafka_topic")
trigger_mode           = dbutils.widgets.get("trigger_mode")
max_files_per_trigger  = int(dbutils.widgets.get("max_files_per_trigger"))

bronze_table           = f"{bronze_database}.mortgage_applications"
quarantine_table       = f"{bronze_database}.mortgage_applications_quarantine"

print(f"Source path       : {source_path}")
print(f"Bronze table      : {bronze_table}")
print(f"Quarantine table  : {quarantine_table}")
print(f"Trigger mode      : {trigger_mode}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Imports

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, DoubleType, LongType, TimestampType, DateType
)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Explicit Schema Definition
# MAGIC
# MAGIC An explicit schema is defined here for type safety and to avoid schema inference
# MAGIC latency on large datasets. `cloudFiles.schemaEvolutionMode = addNewColumns` still
# MAGIC allows Databricks to add new columns as the upstream schema evolves.

# COMMAND ----------

MORTGAGE_SCHEMA = StructType([
    StructField("application_id",        StringType(),    nullable=False),
    StructField("ssn_hash",              StringType(),    nullable=False),
    StructField("applicant_name",        StringType(),    nullable=True),
    StructField("income",                DoubleType(),    nullable=True),
    StructField("property_address",      StringType(),    nullable=True),
    StructField("loan_amount",           DoubleType(),    nullable=True),
    StructField("submission_timestamp",  TimestampType(), nullable=True),
    StructField("geo_lat",               DoubleType(),    nullable=True),
    StructField("geo_lng",               DoubleType(),    nullable=True),
    StructField("raw_payload",           StringType(),    nullable=True),
])

# COMMAND ----------
# MAGIC %md
# MAGIC ## Database and Table Provisioning
# MAGIC
# MAGIC Tables are created with `IF NOT EXISTS` so this cell is idempotent.
# MAGIC CDF is enabled via `TBLPROPERTIES` and re-asserted with `ALTER TABLE` to handle
# MAGIC cases where the table was created without CDF enabled.

# COMMAND ----------

spark.sql(f"""
    CREATE DATABASE IF NOT EXISTS {bronze_database}
    COMMENT 'Bronze layer — raw ingested data, no transformations applied'
    LOCATION '/mnt/datalake/bronze'
""")

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {bronze_table} (
        application_id          STRING         NOT NULL,
        ssn_hash                STRING         NOT NULL,
        applicant_name          STRING,
        income                  DOUBLE,
        property_address        STRING,
        loan_amount             DOUBLE,
        submission_timestamp    TIMESTAMP,
        geo_lat                 DOUBLE,
        geo_lng                 DOUBLE,
        raw_payload             STRING,
        _ingestion_timestamp    TIMESTAMP      NOT NULL,
        _source_topic           STRING         NOT NULL,
        _kafka_offset           LONG,
        ingestion_date          DATE
    )
    USING DELTA
    PARTITIONED BY (ingestion_date)
    TBLPROPERTIES (
        'delta.enableChangeDataFeed'        = 'true',
        'delta.autoOptimize.optimizeWrite'  = 'true',
        'delta.autoOptimize.autoCompact'    = 'true',
        'delta.minReaderVersion'            = '2',
        'delta.minWriterVersion'            = '4'
    )
    COMMENT 'Raw mortgage application events — append-only, CDF enabled'
""")

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {quarantine_table} (
        application_id          STRING,
        ssn_hash                STRING,
        applicant_name          STRING,
        income                  DOUBLE,
        property_address        STRING,
        loan_amount             DOUBLE,
        submission_timestamp    TIMESTAMP,
        geo_lat                 DOUBLE,
        geo_lng                 DOUBLE,
        raw_payload             STRING,
        _ingestion_timestamp    TIMESTAMP,
        _source_topic           STRING,
        _kafka_offset           LONG,
        ingestion_date          DATE,
        quarantine_reason       STRING         NOT NULL,
        _quarantine_timestamp   TIMESTAMP      NOT NULL,
        _batch_id               LONG           NOT NULL
    )
    USING DELTA
    TBLPROPERTIES (
        'delta.autoOptimize.optimizeWrite' = 'true'
    )
    COMMENT 'Quarantined records from bronze ingestion — null IDs, invalid income'
""")

# Ensure CDF is enabled even on pre-existing tables
spark.sql(f"""
    ALTER TABLE {bronze_table}
    SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
""")

print("✓ Databases and tables provisioned.")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Auto Loader Stream Configuration
# MAGIC
# MAGIC Reads from the ADLS Gen2 path where Event Hub Capture writes JSON files.
# MAGIC `cloudFiles.schemaEvolutionMode = addNewColumns` ensures that new fields in
# MAGIC the upstream event schema are automatically added to the Delta table via
# MAGIC `mergeSchema = true` on write.
# MAGIC
# MAGIC **Alternative Kafka mode:** See the commented block below if reading directly from
# MAGIC the Kafka/Event Hub endpoint rather than from captured files.

# COMMAND ----------

raw_stream = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format",               "json")
    .option("cloudFiles.schemaLocation",        schema_location)
    .option("cloudFiles.inferColumnTypes",      "true")
    .option("cloudFiles.schemaEvolutionMode",   "addNewColumns")
    .option("cloudFiles.maxFilesPerTrigger",    max_files_per_trigger)
    .option("cloudFiles.includeExistingFiles",  "true")
    .option("cloudFiles.useNotifications",      "false")   # set true with Azure Event Grid
    .schema(MORTGAGE_SCHEMA)
    .load(source_path)
)

# ── Alternative: read directly from Kafka / Azure Event Hub ──────────────────
# Uncomment and populate the secret scope values for Kafka-native ingestion.
#
# KAFKA_BOOTSTRAP  = dbutils.secrets.get("mortgage-fraud", "kafka-bootstrap-servers")
# KAFKA_SASL_KEY   = dbutils.secrets.get("mortgage-fraud", "kafka-sasl-key")
# EH_CONN_STR      = dbutils.secrets.get("mortgage-fraud", "event-hub-connection-string")
#
# raw_stream = (
#     spark.readStream
#     .format("kafka")
#     .option("kafka.bootstrap.servers",    KAFKA_BOOTSTRAP)
#     .option("subscribe",                  kafka_topic)
#     .option("startingOffsets",            "latest")
#     .option("kafka.security.protocol",    "SASL_SSL")
#     .option("kafka.sasl.mechanism",       "PLAIN")
#     .option("kafka.sasl.jaas.config",
#             f'kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required '
#             f'username="$ConnectionString" password="{EH_CONN_STR}";')
#     .option("failOnDataLoss",             "false")
#     .load()
#     .select(F.from_json(F.col("value").cast("string"), MORTGAGE_SCHEMA).alias("data"),
#             F.col("offset").alias("_kafka_offset"),
#             F.col("topic").alias("_source_topic"))
#     .select("data.*", "_kafka_offset", "_source_topic")
# )
# ─────────────────────────────────────────────────────────────────────────────

# Add system columns
enriched_stream = (
    raw_stream
    .withColumn("_ingestion_timestamp", F.current_timestamp())
    .withColumn("_source_topic",        F.lit(kafka_topic))
    .withColumn("_kafka_offset",
                F.col("_kafka_offset")
                if "_kafka_offset" in raw_stream.columns
                else F.lit(-1).cast(LongType()))
    .withColumn("ingestion_date",
                F.to_date(F.col("submission_timestamp")))
)

# COMMAND ----------
# MAGIC %md
# MAGIC ## foreachBatch: Route Valid and Quarantine Records
# MAGIC
# MAGIC Using `foreachBatch` to write to two separate tables atomically per micro-batch.
# MAGIC The valid records go to `bronze.mortgage_applications` with `mergeSchema = true`
# MAGIC to pick up any addNewColumns from the Auto Loader schema evolution.

# COMMAND ----------

def _build_quarantine_reason_col(df):
    """Attach a human-readable quarantine_reason to each offending record."""
    return df.withColumn(
        "quarantine_reason",
        F.when(F.col("application_id").isNull(), F.lit("NULL_APPLICATION_ID"))
         .when(F.col("ssn_hash").isNull(), F.lit("NULL_SSN_HASH"))
         .when(F.col("income").isNull(), F.lit("NULL_INCOME"))
         .when(F.col("income") <= 0, F.lit("NON_POSITIVE_INCOME"))
         .otherwise(F.lit("UNKNOWN"))
    )


def process_and_route(batch_df, batch_id: int) -> None:
    """
    Routes each micro-batch into valid (bronze) or quarantined buckets.
    
    Intentionally does NOT raise on quarantine insert failure — a failed
    quarantine write is logged but does not block valid record writes.
    """
    batch_df.cache()

    invalid_cond = (
        F.col("application_id").isNull()
        | F.col("ssn_hash").isNull()
        | F.col("income").isNull()
        | (F.col("income") <= 0)
    )

    valid_df = batch_df.filter(~invalid_cond)
    invalid_df = (
        _build_quarantine_reason_col(batch_df.filter(invalid_cond))
        .withColumn("_quarantine_timestamp", F.current_timestamp())
        .withColumn("_batch_id", F.lit(batch_id).cast(LongType()))
    )

    valid_count    = valid_df.count()
    invalid_count  = invalid_df.count()
    print(f"Batch {batch_id}: {valid_count} valid, {invalid_count} quarantined")

    # ── Write valid records ───────────────────────────────────────────────────
    if valid_count > 0:
        (
            valid_df.write
            .format("delta")
            .mode("append")
            .option("mergeSchema", "true")
            .partitionBy("ingestion_date")
            .saveAsTable(bronze_table)
        )

    # ── Write quarantined records ─────────────────────────────────────────────
    if invalid_count > 0:
        try:
            (
                invalid_df.write
                .format("delta")
                .mode("append")
                .saveAsTable(quarantine_table)
            )
        except Exception as qe:
            print(f"WARNING — Quarantine write failed for batch {batch_id}: {qe}")

    batch_df.unpersist()


# COMMAND ----------
# MAGIC %md
# MAGIC ## Start Streaming Query

# COMMAND ----------

write_options = (
    enriched_stream.writeStream
    .foreachBatch(process_and_route)
    .option("checkpointLocation", checkpoint_path)
    .queryName("bronze_mortgage_ingestion")
)

# Select trigger mode
if trigger_mode == "availableNow":
    query = write_options.trigger(availableNow=True).start()
elif trigger_mode == "continuous":
    query = write_options.trigger(continuous="1 second").start()
else:
    # e.g. "processingTime=60 seconds"
    process_time = trigger_mode.replace("processingTime=", "").strip()
    query = write_options.trigger(processingTime=process_time).start()

query.awaitTermination()

# COMMAND ----------
# MAGIC %md
# MAGIC ## Post-Ingestion Metrics

# COMMAND ----------

bronze_count      = spark.table(bronze_table).count()
quarantine_count  = spark.table(quarantine_table).count()

print(f"bronze.mortgage_applications           row count : {bronze_count:,}")
print(f"bronze.mortgage_applications_quarantine row count : {quarantine_count:,}")

spark.sql(f"DESCRIBE HISTORY {bronze_table} LIMIT 3").show(truncate=False)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Verify Change Data Feed is Active

# COMMAND ----------

spark.sql(f"SHOW TBLPROPERTIES {bronze_table}") \
     .filter(F.col("key") == "delta.enableChangeDataFeed") \
     .show()
