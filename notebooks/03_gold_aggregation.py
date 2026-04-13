# Databricks notebook source

# COMMAND ----------
# MAGIC %md
# MAGIC # Notebook 03 — Gold Aggregation: Feature Tables & Fraud Signals
# MAGIC
# MAGIC **Layer:** Gold (Business-level aggregations for rule evaluation and ML features)
# MAGIC **Source:** `silver.mortgage_applications_clean`
# MAGIC
# MAGIC **Target tables:**
# MAGIC
# MAGIC | Table | Description |
# MAGIC |-------|-------------|
# MAGIC | `gold.fraud_velocity_metrics` | Rolling window app-count signals per applicant |
# MAGIC | `gold.geo_anomaly_flags` | Haversine-based geographic distance anomalies |
# MAGIC | `gold.income_risk_profiles` | Loan-to-income ratio percentile profiles by risk band |
# MAGIC | `gold.fraud_score_history` | Schema-only table; populated by Notebook 04 |
# MAGIC | `gold.dashboard_summary` | 15-min-refreshed KPI snapshot for monitoring dashboards |
# MAGIC
# MAGIC **Scheduling:** Run after Silver notebook completes. Recommended: every 15 minutes via Databricks Job with a dependency on Notebook 02.

# COMMAND ----------
# MAGIC %md
# MAGIC ## Parameters

# COMMAND ----------

dbutils.widgets.text("gold_database",           "gold",   "Gold Database Name")
dbutils.widgets.text("silver_clean_table",
                     "silver.mortgage_applications_clean",
                     "Source Silver Clean Table")
dbutils.widgets.text("lookback_days",            "90",     "Historical Lookback Days (for full recompute)")
dbutils.widgets.text("incremental_mode",         "true",   "Incremental Mode (true | false)")

gold_database      = dbutils.widgets.get("gold_database")
silver_clean_table = dbutils.widgets.get("silver_clean_table")
lookback_days      = int(dbutils.widgets.get("lookback_days"))
incremental_mode   = dbutils.widgets.get("incremental_mode").lower() == "true"

print(f"Gold database   : {gold_database}")
print(f"Source table    : {silver_clean_table}")
print(f"Lookback days   : {lookback_days}")
print(f"Incremental mode: {incremental_mode}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Imports

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import (
    StructType, StructField,
    StringType, DoubleType, IntegerType,
    LongType, TimestampType, DateType,
    BooleanType, ArrayType, MapType
)
from delta.tables import DeltaTable
import math

# COMMAND ----------
# MAGIC %md
# MAGIC ## Database and Table Provisioning

# COMMAND ----------

spark.sql(f"""
    CREATE DATABASE IF NOT EXISTS {gold_database}
    COMMENT 'Gold layer — fraud signals, feature tables, and dashboard aggregations'
    LOCATION '/mnt/datalake/gold'
""")

# ── gold.fraud_velocity_metrics ─────────────────────────────────────────────
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {gold_database}.fraud_velocity_metrics (
        application_id          STRING    NOT NULL,
        ssn_hash                STRING    NOT NULL,
        submission_timestamp    TIMESTAMP NOT NULL,
        app_count_10min         LONG,
        app_count_1hr           LONG,
        app_count_24hr          LONG,
        velocity_flag           BOOLEAN,
        computed_at             TIMESTAMP NOT NULL
    )
    USING DELTA
    TBLPROPERTIES (
        'delta.enableChangeDataFeed'       = 'true',
        'delta.autoOptimize.optimizeWrite' = 'true'
    )
    COMMENT 'Rolling window application frequency signals per ssn_hash'
""")

# ── gold.geo_anomaly_flags ───────────────────────────────────────────────────
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {gold_database}.geo_anomaly_flags (
        application_id          STRING    NOT NULL,
        ssn_hash                STRING    NOT NULL,
        submission_timestamp    TIMESTAMP NOT NULL,
        geo_lat                 DOUBLE,
        geo_lng                 DOUBLE,
        prev_lat                DOUBLE,
        prev_lng                DOUBLE,
        distance_km             DOUBLE,
        geo_anomaly             BOOLEAN,
        hours_since_prev        DOUBLE,
        computed_at             TIMESTAMP NOT NULL
    )
    USING DELTA
    TBLPROPERTIES (
        'delta.enableChangeDataFeed'       = 'true',
        'delta.autoOptimize.optimizeWrite' = 'true'
    )
    COMMENT 'Haversine-based geographic distance anomalies between consecutive applications'
""")

# ── gold.income_risk_profiles ────────────────────────────────────────────────
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {gold_database}.income_risk_profiles (
        risk_band               STRING    NOT NULL,
        application_count       LONG,
        anomaly_count           LONG,
        avg_loan_to_income      DOUBLE,
        p25_loan_to_income      DOUBLE,
        p50_loan_to_income      DOUBLE,
        p75_loan_to_income      DOUBLE,
        p95_loan_to_income      DOUBLE,
        computed_at             TIMESTAMP NOT NULL
    )
    USING DELTA
    TBLPROPERTIES (
        'delta.autoOptimize.optimizeWrite' = 'true'
    )
    COMMENT 'Loan-to-income ratio percentile profiles grouped by inferred risk band'
""")

# ── gold.fraud_score_history ─────────────────────────────────────────────────
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {gold_database}.fraud_score_history (
        application_id          STRING    NOT NULL,
        ssn_hash                STRING    NOT NULL,
        rules_score             DOUBLE,
        ml_score                DOUBLE,
        final_score             DOUBLE,
        risk_band               STRING,
        decision_timestamp      TIMESTAMP,
        model_version           STRING,
        triggered_rules         ARRAY<STRING>,
        shap_values             MAP<STRING, DOUBLE>,
        decision_date           DATE
    )
    USING DELTA
    PARTITIONED BY (risk_band, decision_date)
    TBLPROPERTIES (
        'delta.enableChangeDataFeed'       = 'true',
        'delta.autoOptimize.optimizeWrite' = 'true'
    )
    COMMENT 'Fraud scoring history — written by ML Batch Scoring notebook 04'
""")
spark.sql(f"OPTIMIZE {gold_database}.fraud_score_history ZORDER BY (ssn_hash)")

# ── gold.dashboard_summary ───────────────────────────────────────────────────
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {gold_database}.dashboard_summary (
        summary_timestamp       TIMESTAMP NOT NULL,
        apps_today              LONG,
        apps_this_week          LONG,
        apps_this_month         LONG,
        high_risk_count         LONG,
        medium_risk_count       LONG,
        low_risk_count          LONG,
        pending_review_count    LONG,
        avg_ml_score            DOUBLE,
        avg_rules_score         DOUBLE
    )
    USING DELTA
    TBLPROPERTIES (
        'delta.autoOptimize.optimizeWrite' = 'true'
    )
    COMMENT 'Dashboard KPI snapshot — refreshed every 15 min by this notebook'
""")

print("✓ Gold tables provisioned.")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Load Silver Data
# MAGIC
# MAGIC In incremental mode: read only records submitted in the last `lookback_days` days
# MAGIC (re-computation window ensures windowed metrics are accurate for recent records).

# COMMAND ----------

if incremental_mode:
    cutoff = F.date_sub(F.current_date(), lookback_days)
    silver_df = (
        spark.table(silver_clean_table)
        .filter(F.to_date(F.col("submission_timestamp")) >= cutoff)
    )
    print(f"Incremental mode: loading records from last {lookback_days} days.")
else:
    silver_df = spark.table(silver_clean_table)
    print("Full recompute mode: loading all silver records.")

silver_df.cache()
total = silver_df.count()
print(f"Silver records loaded: {total:,}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Table 1: fraud_velocity_metrics
# MAGIC
# MAGIC Uses `Window.rangeBetween` on `submission_timestamp` cast to Unix epoch (seconds).
# MAGIC
# MAGIC | Window | Duration |
# MAGIC |--------|----------|
# MAGIC | 10 min | -600 seconds |
# MAGIC | 1 hour | -3,600 seconds |
# MAGIC | 24 hours | -86,400 seconds |

# COMMAND ----------

# Window specifications keyed on ssn_hash ordered by Unix timestamp (seconds)
ts_col = F.col("submission_timestamp").cast(LongType())

w_10min = (
    Window.partitionBy("ssn_hash")
    .orderBy(ts_col)
    .rangeBetween(-600, 0)
)
w_1hr = (
    Window.partitionBy("ssn_hash")
    .orderBy(ts_col)
    .rangeBetween(-3_600, 0)
)
w_24hr = (
    Window.partitionBy("ssn_hash")
    .orderBy(ts_col)
    .rangeBetween(-86_400, 0)
)

velocity_df = (
    silver_df
    .withColumn("_ts_epoch", ts_col)
    .withColumn("app_count_10min", F.count("application_id").over(w_10min))
    .withColumn("app_count_1hr",   F.count("application_id").over(w_1hr))
    .withColumn("app_count_24hr",  F.count("application_id").over(w_24hr))
    .withColumn("velocity_flag",   F.col("app_count_10min") > 3)
    .withColumn("computed_at",     F.current_timestamp())
    .select(
        "application_id",
        "ssn_hash",
        "submission_timestamp",
        "app_count_10min",
        "app_count_1hr",
        "app_count_24hr",
        "velocity_flag",
        "computed_at"
    )
)

(
    DeltaTable.forName(spark, f"{gold_database}.fraud_velocity_metrics")
    .alias("t")
    .merge(
        velocity_df.alias("s"),
        "t.application_id = s.application_id"
    )
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute()
)

print(f"✓ fraud_velocity_metrics: {velocity_df.count():,} rows upserted.")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Table 2: geo_anomaly_flags
# MAGIC
# MAGIC For each application, compute the **Haversine distance** to the previous application
# MAGIC by the same applicant (`ssn_hash`), ordered by `submission_timestamp`.
# MAGIC A **geo anomaly** is flagged when:
# MAGIC - A prior application exists for the same ssn_hash, AND
# MAGIC - The distance to the prior location exceeds **500 km**, AND
# MAGIC - The prior application was submitted within the last **2 hours**

# COMMAND ----------

# ── Haversine UDF ───────────────────────────────────────────────────────────
@F.udf(DoubleType())
def haversine_km(lat1, lng1, lat2, lng2):
    """Returns great-circle distance in kilometres between two lat/lng points."""
    if None in (lat1, lng1, lat2, lng2):
        return None
    R = 6_371.0
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    dphi   = math.radians(lat2 - lat1)
    dlambda = math.radians(lng2 - lng1)
    a = (math.sin(dphi / 2) ** 2
         + math.cos(phi1) * math.cos(phi2) * math.sin(dlambda / 2) ** 2)
    return 2 * R * math.asin(math.sqrt(min(1.0, a)))


# ── Window ordered per applicant ─────────────────────────────────────────────
order_window = Window.partitionBy("ssn_hash").orderBy("submission_timestamp")

geo_df = (
    silver_df
    .withColumn("prev_lat",       F.lag("geo_lat",            1).over(order_window))
    .withColumn("prev_lng",       F.lag("geo_lng",            1).over(order_window))
    .withColumn("prev_timestamp", F.lag("submission_timestamp", 1).over(order_window))
    .withColumn(
        "hours_since_prev",
        (F.col("submission_timestamp").cast(LongType())
         - F.col("prev_timestamp").cast(LongType())) / 3_600.0
    )
    .withColumn(
        "distance_km",
        haversine_km(
            F.col("geo_lat"),  F.col("geo_lng"),
            F.col("prev_lat"), F.col("prev_lng")
        )
    )
    .withColumn(
        "geo_anomaly",
        F.col("prev_lat").isNotNull()
        & (F.col("hours_since_prev") <= 2.0)
        & (F.col("distance_km") > 500.0)
    )
    .withColumn("computed_at", F.current_timestamp())
    .select(
        "application_id",
        "ssn_hash",
        "submission_timestamp",
        "geo_lat",
        "geo_lng",
        "prev_lat",
        "prev_lng",
        "distance_km",
        "geo_anomaly",
        "hours_since_prev",
        "computed_at"
    )
)

(
    DeltaTable.forName(spark, f"{gold_database}.geo_anomaly_flags")
    .alias("t")
    .merge(
        geo_df.alias("s"),
        "t.application_id = s.application_id"
    )
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute()
)

anomaly_count = geo_df.filter(F.col("geo_anomaly") == True).count()
print(f"✓ geo_anomaly_flags: {geo_df.count():,} rows upserted, {anomaly_count:,} anomalies flagged.")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Table 3: income_risk_profiles
# MAGIC
# MAGIC Computes `loan_to_income_ratio = loan_amount / income` and groups by inferred risk band:
# MAGIC - **HIGH**: ratio > 10
# MAGIC - **MEDIUM**: 5 < ratio ≤ 10
# MAGIC - **LOW**: ratio ≤ 5

# COMMAND ----------

income_df = (
    silver_df
    .filter(F.col("income") > 0)
    .withColumn(
        "loan_to_income_ratio",
        F.coalesce(F.col("loan_to_income_ratio"),
                   F.col("loan_amount") / F.col("income"))
    )
    .withColumn(
        "income_anomaly_flag",
        (F.col("loan_to_income_ratio") > 10).cast(IntegerType())
    )
    .withColumn(
        "risk_band",
        F.when(F.col("loan_to_income_ratio") > 10, F.lit("HIGH"))
         .when(F.col("loan_to_income_ratio") > 5,  F.lit("MEDIUM"))
         .otherwise(F.lit("LOW"))
    )
)

income_risk_df = (
    income_df
    .groupBy("risk_band")
    .agg(
        F.count("application_id").alias("application_count"),
        F.sum("income_anomaly_flag").alias("anomaly_count"),
        F.avg("loan_to_income_ratio").alias("avg_loan_to_income"),
        F.percentile_approx("loan_to_income_ratio", 0.25).alias("p25_loan_to_income"),
        F.percentile_approx("loan_to_income_ratio", 0.50).alias("p50_loan_to_income"),
        F.percentile_approx("loan_to_income_ratio", 0.75).alias("p75_loan_to_income"),
        F.percentile_approx("loan_to_income_ratio", 0.95).alias("p95_loan_to_income"),
    )
    .withColumn("computed_at", F.current_timestamp())
)

(
    DeltaTable.forName(spark, f"{gold_database}.income_risk_profiles")
    .alias("t")
    .merge(income_risk_df.alias("s"), "t.risk_band = s.risk_band")
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute()
)

print("✓ income_risk_profiles upserted.")
income_risk_df.show(truncate=False)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Table 5: dashboard_summary
# MAGIC
# MAGIC Joins silver and gold tables to produce a KPI snapshot.
# MAGIC Replaces the previous summary via `TRUNCATE` + `INSERT` (no history needed).

# COMMAND ----------

dashboard_df = spark.sql(f"""
    SELECT
        CURRENT_TIMESTAMP()  AS summary_timestamp,
        COUNT(CASE WHEN DATE(ma.submission_timestamp) = CURRENT_DATE() THEN 1 END)
                             AS apps_today,
        COUNT(CASE WHEN DATE(ma.submission_timestamp)
                        >= DATE_TRUNC('week', CURRENT_DATE())   THEN 1 END)
                             AS apps_this_week,
        COUNT(CASE WHEN DATE(ma.submission_timestamp)
                        >= DATE_TRUNC('month', CURRENT_DATE())  THEN 1 END)
                             AS apps_this_month,
        COUNT(CASE WHEN fsh.risk_band = 'HIGH'   THEN 1 END) AS high_risk_count,
        COUNT(CASE WHEN fsh.risk_band = 'MEDIUM' THEN 1 END) AS medium_risk_count,
        COUNT(CASE WHEN fsh.risk_band = 'LOW'    THEN 1 END) AS low_risk_count,
        COUNT(CASE WHEN fsh.risk_band IS NULL     THEN 1 END) AS pending_review_count,
        AVG(fsh.ml_score)    AS avg_ml_score,
        AVG(fsh.rules_score) AS avg_rules_score
    FROM {silver_clean_table} ma
    LEFT JOIN {gold_database}.fraud_score_history fsh
        ON ma.application_id = fsh.application_id
""")

spark.sql(f"TRUNCATE TABLE {gold_database}.dashboard_summary")
dashboard_df.write.format("delta").mode("append").saveAsTable(f"{gold_database}.dashboard_summary")

print("✓ dashboard_summary refreshed.")
dashboard_df.show(truncate=False)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Table Count Verification

# COMMAND ----------

tables = [
    f"{gold_database}.fraud_velocity_metrics",
    f"{gold_database}.geo_anomaly_flags",
    f"{gold_database}.income_risk_profiles",
    f"{gold_database}.fraud_score_history",
    f"{gold_database}.dashboard_summary",
]

print("\n─── Gold Table Row Counts ───────────────────────────────────────")
for t in tables:
    try:
        n = spark.table(t).count()
        print(f"  {t:<50s}: {n:>10,}")
    except Exception as exc:
        print(f"  {t:<50s}: ERROR — {exc}")
print("─────────────────────────────────────────────────────────────────")

silver_df.unpersist()
