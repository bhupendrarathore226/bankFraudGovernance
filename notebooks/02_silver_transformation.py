# Databricks notebook source

# COMMAND ----------
# MAGIC %md
# MAGIC # Notebook 02 — Silver Transformation: Mortgage Applications
# MAGIC
# MAGIC **Layer:** Silver (Cleansed + Deduplicated)
# MAGIC **Source:** `bronze.mortgage_applications` via **Change Data Feed** (`readChangeFeed = true`)
# MAGIC **Target tables:**
# MAGIC - `silver.mortgage_applications_clean`    — validated, deduplicated, normalised
# MAGIC - `silver.mortgage_applications_rejected` — failed validation with `rejection_reason`
# MAGIC
# MAGIC **Deduplication key:** `(ssn_hash, property_address_hash, submission_date)`
# MAGIC → MERGE INTO keeps the record with the latest `submission_timestamp` per key.
# MAGIC
# MAGIC **Validation rules applied:**
# MAGIC | Rule | Condition |
# MAGIC |------|-----------|
# MAGIC | Income range | `10,000 ≤ income ≤ 10,000,000` |
# MAGIC | Loan amount range | `50,000 ≤ loan_amount ≤ 5,000,000` |
# MAGIC | Geo latitude | `-90 ≤ geo_lat ≤ 90` |
# MAGIC | Geo longitude | `-180 ≤ geo_lng ≤ 180` |
# MAGIC
# MAGIC **Derived columns added:**
# MAGIC | Column | Formula |
# MAGIC |--------|---------|
# MAGIC | `loan_to_income_ratio` | `loan_amount / income` |
# MAGIC | `property_address_hash` | `SHA-256(lower(trim(property_address)))` |
# MAGIC | `submission_date` | `DATE(submission_timestamp)` |
# MAGIC | `submission_year` | `YEAR(submission_timestamp)` (partition) |
# MAGIC | `submission_month` | `MONTH(submission_timestamp)` (partition) |
# MAGIC | `_last_updated` | `CURRENT_TIMESTAMP()` at write time |

# COMMAND ----------
# MAGIC %md
# MAGIC ## Parameters

# COMMAND ----------

dbutils.widgets.text("starting_version",       "latest",  "CDF Starting Version (latest | 0 | <version>)")
dbutils.widgets.text("silver_database",         "silver",  "Silver Database Name")
dbutils.widgets.text("bronze_table",            "bronze.mortgage_applications", "Source Bronze Table")
dbutils.widgets.text("checkpoint_path",
                     "/mnt/datalake/checkpoints/silver/mortgage_applications_clean/",
                     "Checkpoint Path")
dbutils.widgets.text("trigger_mode",            "availableNow", "Trigger Mode")

starting_version   = dbutils.widgets.get("starting_version")
silver_database    = dbutils.widgets.get("silver_database")
bronze_table       = dbutils.widgets.get("bronze_table")
checkpoint_path    = dbutils.widgets.get("checkpoint_path")
trigger_mode       = dbutils.widgets.get("trigger_mode")

silver_clean_table    = f"{silver_database}.mortgage_applications_clean"
silver_rejected_table = f"{silver_database}.mortgage_applications_rejected"

print(f"Bronze source  : {bronze_table}")
print(f"Silver clean   : {silver_clean_table}")
print(f"Silver rejected: {silver_rejected_table}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Imports

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import (
    StructType, StructField,
    StringType, DoubleType, IntegerType,
    TimestampType, DateType, ArrayType
)
from delta.tables import DeltaTable

# COMMAND ----------
# MAGIC %md
# MAGIC ## Database and Table Provisioning

# COMMAND ----------

spark.sql(f"""
    CREATE DATABASE IF NOT EXISTS {silver_database}
    COMMENT 'Silver layer — cleansed, deduplicated, validated records'
    LOCATION '/mnt/datalake/silver'
""")

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {silver_clean_table} (
        application_id          STRING        NOT NULL,
        ssn_hash                STRING        NOT NULL,
        applicant_name          STRING,
        income                  DOUBLE,
        property_address        STRING,
        property_address_hash   STRING,
        loan_amount             DOUBLE,
        loan_to_income_ratio    DOUBLE,
        submission_timestamp    TIMESTAMP,
        submission_date         DATE,
        submission_year         INT,
        submission_month        INT,
        geo_lat                 DOUBLE,
        geo_lng                 DOUBLE,
        raw_payload             STRING,
        _ingestion_timestamp    TIMESTAMP,
        _source_topic           STRING,
        _last_updated           TIMESTAMP     NOT NULL
    )
    USING DELTA
    PARTITIONED BY (submission_year, submission_month)
    TBLPROPERTIES (
        'delta.enableChangeDataFeed'       = 'true',
        'delta.autoOptimize.optimizeWrite' = 'true',
        'delta.autoOptimize.autoCompact'   = 'true'
    )
    COMMENT 'Cleansed, deduplicated mortgage applications — MERGE-based upsert from bronze CDF'
""")

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {silver_rejected_table} (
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
        validation_errors       ARRAY<STRING>  NOT NULL,
        rejection_reason        STRING         NOT NULL,
        _rejection_timestamp    TIMESTAMP      NOT NULL,
        _source_batch_id        STRING
    )
    USING DELTA
    TBLPROPERTIES (
        'delta.autoOptimize.optimizeWrite' = 'true'
    )
    COMMENT 'Records that failed silver validation — retained for ops review'
""")

spark.sql(f"ALTER TABLE {silver_clean_table} SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')")
print("✓ Silver tables provisioned.")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Helper Functions: Normalisation

# COMMAND ----------

def normalise_address(address_col):
    """
    Normalises a property address column:
    - Strips leading/trailing whitespace
    - Collapses multiple whitespace to single space
    - Lowercases the entire string
    """
    return F.regexp_replace(F.trim(F.lower(address_col)), r"\s+", " ")


def standardise_name(name_col):
    """Title-cases applicant name and trims whitespace."""
    return F.initcap(F.trim(name_col))

# COMMAND ----------
# MAGIC %md
# MAGIC ## Validation Function
# MAGIC
# MAGIC Returns each row with:
# MAGIC - `validation_errors`: `ARRAY<STRING>` of all failing rule names (empty = valid)
# MAGIC - `is_valid`: `BOOLEAN` shortcut

# COMMAND ----------

def apply_validations(df):
    """
    Appends validation_errors array and is_valid flag.
    Rules are non-destructive — all columns are preserved.
    """
    return (
        df
        .withColumn(
            "validation_errors",
            # array_compact removes nulls (produced by .when() non-matches)
            F.array_compact(
                F.array(
                    F.when(
                        ~F.col("income").between(10_000, 10_000_000),
                        F.lit("INCOME_OUT_OF_RANGE")
                    ),
                    F.when(
                        ~F.col("loan_amount").between(50_000, 5_000_000),
                        F.lit("LOAN_AMOUNT_OUT_OF_RANGE")
                    ),
                    F.when(
                        F.col("income").isNull() | (F.col("income") == 0),
                        F.lit("NULL_OR_ZERO_INCOME")
                    ),
                    F.when(
                        F.col("loan_amount").isNull(),
                        F.lit("NULL_LOAN_AMOUNT")
                    ),
                    F.when(
                        F.col("geo_lat").isNotNull()
                        & ~F.col("geo_lat").between(-90.0, 90.0),
                        F.lit("GEO_LAT_OUT_OF_RANGE")
                    ),
                    F.when(
                        F.col("geo_lng").isNotNull()
                        & ~F.col("geo_lng").between(-180.0, 180.0),
                        F.lit("GEO_LNG_OUT_OF_RANGE")
                    ),
                )
            )
        )
        .withColumn("is_valid", F.size(F.col("validation_errors")) == 0)
    )

# COMMAND ----------
# MAGIC %md
# MAGIC ## foreachBatch: Deduplicate, Validate, MERGE to Silver
# MAGIC
# MAGIC **Processing order per micro-batch:**
# MAGIC 1. Filter CDF to `insert` and `update_postimage` rows only (skip `delete`)
# MAGIC 2. Add derived columns (hash, ratio, partition keys)
# MAGIC 3. Normalise string fields
# MAGIC 4. Apply validation rules
# MAGIC 5. Deduplicate within the batch using a window (keep latest per key)
# MAGIC 6. MERGE valid records into `silver.mortgage_applications_clean`
# MAGIC 7. Append invalid records to `silver.mortgage_applications_rejected`

# COMMAND ----------

def upsert_to_silver(micro_batch_df, batch_id: int) -> None:
    micro_batch_df.cache()

    # ── Step 1: Only process inserts and updates ──────────────────────────────
    upsert_df = (
        micro_batch_df
        .filter(F.col("_change_type").isin("insert", "update_postimage"))
        .drop("_change_type", "_commit_version", "_commit_timestamp")
    )

    if upsert_df.rdd.isEmpty():
        print(f"Batch {batch_id}: no insert/update rows — skipping.")
        micro_batch_df.unpersist()
        return

    # ── Step 2: Derived columns ───────────────────────────────────────────────
    enriched_df = (
        upsert_df
        .withColumn("property_address",     normalise_address(F.col("property_address")))
        .withColumn("applicant_name",       standardise_name(F.col("applicant_name")))
        .withColumn("property_address_hash",
                    F.sha2(F.col("property_address"), 256))
        .withColumn("loan_to_income_ratio",
                    F.when(F.col("income") > 0,
                           F.col("loan_amount") / F.col("income"))
                     .otherwise(F.lit(None).cast("double")))
        .withColumn("submission_date",  F.to_date(F.col("submission_timestamp")))
        .withColumn("submission_year",  F.year(F.col("submission_timestamp")))
        .withColumn("submission_month", F.month(F.col("submission_timestamp")))
        .withColumn("_last_updated",    F.current_timestamp())
    )

    # ── Step 3: Validate ──────────────────────────────────────────────────────
    validated_df = apply_validations(enriched_df)

    # ── Step 4: Deduplicate within batch — keep latest per dedup key ──────────
    dedup_window = (
        Window
        .partitionBy("ssn_hash", "property_address_hash", "submission_date")
        .orderBy(F.col("submission_timestamp").desc())
    )

    valid_df = (
        validated_df
        .filter(F.col("is_valid"))
        .withColumn("_row_rank", F.row_number().over(dedup_window))
        .filter(F.col("_row_rank") == 1)
        .drop("_row_rank", "validation_errors", "is_valid")
    )

    invalid_df = (
        validated_df
        .filter(~F.col("is_valid"))
        .withColumn("rejection_reason",
                    F.array_join(F.col("validation_errors"), "; "))
        .withColumn("_rejection_timestamp", F.current_timestamp())
        .withColumn("_source_batch_id",     F.lit(str(batch_id)))
        .drop("is_valid", "loan_to_income_ratio", "property_address_hash",
              "submission_date", "submission_year", "submission_month", "_last_updated")
    )

    valid_count   = valid_df.count()
    invalid_count = invalid_df.count()
    print(f"Batch {batch_id}: {valid_count} valid (MERGE), {invalid_count} rejected")

    # ── Step 5: MERGE valid records into silver ───────────────────────────────
    if valid_count > 0:
        silver_table_obj = DeltaTable.forName(spark, silver_clean_table)

        (
            silver_table_obj.alias("target")
            .merge(
                valid_df.alias("source"),
                """
                target.ssn_hash              = source.ssn_hash
                AND target.property_address_hash = source.property_address_hash
                AND target.submission_date    = source.submission_date
                """
            )
            .whenMatchedUpdate(
                condition="source.submission_timestamp > target.submission_timestamp",
                set={col: f"source.{col}" for col in valid_df.columns
                     if col not in ("ssn_hash", "property_address_hash", "submission_date")}
            )
            .whenNotMatchedInsertAll()
            .execute()
        )

    # ── Step 6: Write rejected records ───────────────────────────────────────
    if invalid_count > 0:
        (
            invalid_df.write
            .format("delta")
            .mode("append")
            .saveAsTable(silver_rejected_table)
        )

    micro_batch_df.unpersist()

# COMMAND ----------
# MAGIC %md
# MAGIC ## Read Bronze CDF Stream

# COMMAND ----------

bronze_cdf_stream = (
    spark.readStream
    .format("delta")
    .option("readChangeFeed", "true")
    .option("startingVersion",
            "0" if starting_version == "latest" else starting_version)
    .table(bronze_table)
)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Start Streaming Query

# COMMAND ----------

write_options = (
    bronze_cdf_stream.writeStream
    .foreachBatch(upsert_to_silver)
    .option("checkpointLocation", checkpoint_path)
    .queryName("silver_mortgage_transformation")
)

if trigger_mode == "availableNow":
    query = write_options.trigger(availableNow=True).start()
elif trigger_mode == "continuous":
    query = write_options.trigger(continuous="1 second").start()
else:
    process_time = trigger_mode.replace("processingTime=", "").strip()
    query = write_options.trigger(processingTime=process_time).start()

query.awaitTermination()

# COMMAND ----------
# MAGIC %md
# MAGIC ## Post-Run Metrics

# COMMAND ----------

clean_count    = spark.table(silver_clean_table).count()
rejected_count = spark.table(silver_rejected_table).count()

print(f"silver.mortgage_applications_clean    rows : {clean_count:,}")
print(f"silver.mortgage_applications_rejected rows : {rejected_count:,}")

# Show rejection breakdown
print("\nRejection reason breakdown:")
(
    spark.table(silver_rejected_table)
    .groupBy("rejection_reason")
    .count()
    .orderBy(F.col("count").desc())
    .show(truncate=False)
)
