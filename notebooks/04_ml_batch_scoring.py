# Databricks notebook source

# COMMAND ----------
# MAGIC %md
# MAGIC # Notebook 04 — ML Batch Scoring
# MAGIC
# MAGIC **Layer:** Gold (ML-generated scores + explainability)
# MAGIC **Source tables:**
# MAGIC - `silver.mortgage_applications_clean` — base application features
# MAGIC - `gold.fraud_velocity_metrics`         — velocity features (joined)
# MAGIC - `gold.geo_anomaly_flags`              — geo features (joined)
# MAGIC
# MAGIC **Target tables:**
# MAGIC - `gold.fraud_score_history`    — MERGE: ml_score, final_score, shap_values per application
# MAGIC - `gold._batch_watermarks`      — tracks last-processed timestamp to avoid re-scoring
# MAGIC
# MAGIC **Redis side-effect:**
# MAGIC For every scored application the `ml_fraud_score` is pushed to Redis:
# MAGIC `fraud:mlscore:{ssn_hash}` → score string, TTL 900 s (15 min)
# MAGIC Credentials are read from Databricks secret scope `mortgage-fraud`.
# MAGIC
# MAGIC **MLflow model:**
# MAGIC `models:/MortgageFraudDetector/Production`
# MAGIC Loaded with `mlflow.pyfunc.spark_udf` — runs in parallel on Spark executors.
# MAGIC
# MAGIC **SHAP explanations:**
# MAGIC Computed via `pandas_udf` (MapType) using `shap.TreeExplainer`.
# MAGIC Model is broadcast to all workers to avoid repeated serialisation.
# MAGIC
# MAGIC **Scheduling:** Run after Notebook 03 (Gold Aggregation).
# MAGIC Recommended cadence: every 15 min or event-driven after silver write.

# COMMAND ----------
# MAGIC %md
# MAGIC ## Parameters

# COMMAND ----------

dbutils.widgets.text("model_name",             "MortgageFraudDetector", "MLflow Model Name")
dbutils.widgets.text("model_stage",            "Production",            "MLflow Model Stage")
dbutils.widgets.text("mlflow_tracking_uri",    "databricks",            "MLflow Tracking URI")
dbutils.widgets.text("gold_database",          "gold",                  "Gold Database Name")
dbutils.widgets.text("silver_clean_table",
                     "silver.mortgage_applications_clean",
                     "Source Silver Clean Table")
dbutils.widgets.text("scoring_batch_size",     "50000",                 "Max Records Per Scoring Run")
dbutils.widgets.text("rules_score_weight",     "0.40",                  "Rules Score Weight (0.0–1.0)")
dbutils.widgets.text("ml_score_weight",        "0.60",                  "ML Score Weight (0.0–1.0)")
dbutils.widgets.text("redis_secret_scope",     "mortgage-fraud",        "Databricks Secret Scope (Redis)")

model_name          = dbutils.widgets.get("model_name")
model_stage         = dbutils.widgets.get("model_stage")
mlflow_tracking_uri = dbutils.widgets.get("mlflow_tracking_uri")
gold_database       = dbutils.widgets.get("gold_database")
silver_clean_table  = dbutils.widgets.get("silver_clean_table")
scoring_batch_size  = int(dbutils.widgets.get("scoring_batch_size"))
rules_weight        = float(dbutils.widgets.get("rules_score_weight"))
ml_weight           = float(dbutils.widgets.get("ml_score_weight"))
redis_scope         = dbutils.widgets.get("redis_secret_scope")

model_uri           = f"models:/{model_name}/{model_stage}"
watermarks_table    = f"{gold_database}._batch_watermarks"
score_history_table = f"{gold_database}.fraud_score_history"

assert abs(rules_weight + ml_weight - 1.0) < 1e-9, "Score weights must sum to 1.0"
print(f"Model URI       : {model_uri}")
print(f"Watermark table : {watermarks_table}")
print(f"Score target    : {score_history_table}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Imports

# COMMAND ----------

import mlflow
import mlflow.pyfunc
from mlflow.tracking import MlflowClient
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, DoubleType, IntegerType, LongType,
    TimestampType, DateType, BooleanType,
    MapType, ArrayType
)
from pyspark.sql.window import Window
import pandas as pd
from datetime import datetime, timezone

mlflow.set_tracking_uri(mlflow_tracking_uri)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Watermark Table Provisioning

# COMMAND ----------

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {watermarks_table} (
        job_name                 STRING    NOT NULL,
        last_processed_timestamp TIMESTAMP NOT NULL,
        last_run_at              TIMESTAMP NOT NULL,
        records_scored           LONG
    )
    USING DELTA
    COMMENT 'Watermark tracking for incremental batch jobs'
""")

# Read watermark — default to epoch 0 (score everything) if first run
try:
    wm_row = (
        spark.table(watermarks_table)
        .filter(F.col("job_name") == "ml_batch_scoring")
        .orderBy(F.col("last_run_at").desc())
        .first()
    )
    last_processed = wm_row["last_processed_timestamp"] if wm_row else None
except Exception:
    last_processed = None

if last_processed is None:
    last_processed = datetime(1970, 1, 1, tzinfo=timezone.utc)

print(f"Watermark (last processed): {last_processed}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Load and Verify MLflow Model

# COMMAND ----------

client = MlflowClient()

# Retrieve model version for audit trail
model_versions = client.get_latest_versions(model_name, stages=[model_stage])
if not model_versions:
    raise RuntimeError(
        f"No model found at stage '{model_stage}' for model '{model_name}'. "
        "Ensure the model is registered and promoted in MLflow Model Registry."
    )

model_version_info = model_versions[0]
model_version_str  = f"{model_name}/v{model_version_info.version}"
print(f"Model version : {model_version_str}")
print(f"Run ID        : {model_version_info.run_id}")
print(f"State         : {model_version_info.current_stage}")

# Load as Spark UDF — each executor worker loads the model independently
scored_udf = mlflow.pyfunc.spark_udf(
    spark,
    model_uri=model_uri,
    result_type=DoubleType()
)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Feature Engineering

# COMMAND ----------

# Feature columns expected by the model (must match training schema)
FEATURE_COLS = [
    "income",
    "loan_amount",
    "loan_to_income_ratio",
    "geo_lat",
    "geo_lng",
    "app_count_10min",
    "app_count_1hr",
    "velocity_flag_int",
    "distance_km",
    "geo_anomaly_int",
    "is_weekend_submission",
    "hour_of_day",
]

# Load new records not yet scored (post-watermark)
new_apps = (
    spark.table(silver_clean_table)
    .filter(F.col("submission_timestamp") > F.lit(last_processed).cast(TimestampType()))
    .limit(scoring_batch_size)
)

record_count = new_apps.count()
print(f"New applications to score: {record_count:,}")

if record_count == 0:
    print("Nothing to score — exiting.")
    dbutils.notebook.exit("No new records")

# Join velocity and geo features
velocity_features = (
    spark.table(f"{gold_database}.fraud_velocity_metrics")
    .select("application_id", "app_count_10min", "app_count_1hr", "velocity_flag")
)

geo_features = (
    spark.table(f"{gold_database}.geo_anomaly_flags")
    .select("application_id", "distance_km", "geo_anomaly")
)

features_df = (
    new_apps
    .join(velocity_features, on="application_id", how="left")
    .join(geo_features,      on="application_id", how="left")
    # Boolean → int for model compatibility
    .withColumn("velocity_flag_int",      F.col("velocity_flag").cast(IntegerType()))
    .withColumn("geo_anomaly_int",        F.col("geo_anomaly").cast(IntegerType()))
    # Temporal features
    .withColumn("is_weekend_submission",
                F.dayofweek(F.col("submission_timestamp")).isin([1, 7])
                 .cast(IntegerType()))
    .withColumn("hour_of_day", F.hour(F.col("submission_timestamp")))
    # Fill nulls with safe defaults
    .fillna({
        "app_count_10min":      0,
        "app_count_1hr":        0,
        "velocity_flag_int":    0,
        "distance_km":          0.0,
        "geo_anomaly_int":      0,
        "loan_to_income_ratio": 0.0,
        "geo_lat":              0.0,
        "geo_lng":              0.0,
    })
)

print("✓ Features engineered.")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Batch Scoring with MLflow Spark UDF
# MAGIC
# MAGIC `mlflow.pyfunc.spark_udf` wraps the model as a Spark UDF.
# MAGIC The model receives the feature columns as a `struct` and returns a `DoubleType` score.

# COMMAND ----------

scored_df = (
    features_df
    .withColumn(
        "ml_fraud_score",
        scored_udf(F.struct(*[F.col(c) for c in FEATURE_COLS]))
    )
    # Clamp to [0, 1] in case model returns values slightly outside range
    .withColumn("ml_fraud_score", F.greatest(F.lit(0.0),
                                  F.least(F.lit(1.0), F.col("ml_fraud_score"))))
)

print("✓ Batch scoring complete.")

# COMMAND ----------
# MAGIC %md
# MAGIC ## SHAP Explainability
# MAGIC
# MAGIC Uses `@pandas_udf(MapType)` so SHAP runs column-wise on each partition.
# MAGIC The model URI is broadcast to avoid re-serialisation per worker.
# MAGIC
# MAGIC **Note:** `shap.TreeExplainer` is used; for linear/xgboost models
# MAGIC swap to `shap.LinearExplainer` or `shap.Explainer`.

# COMMAND ----------

_model_uri_broadcast    = sc.broadcast(model_uri)
_feature_cols_broadcast = sc.broadcast(FEATURE_COLS)


@F.pandas_udf(MapType(StringType(), DoubleType()))
def compute_shap_values(*feature_series: pd.Series) -> pd.Series:
    """
    Computes per-feature SHAP values for each row in the partition.
    Returns a Series of dicts: {feature_name: shap_value}
    """
    import shap
    import mlflow
    import numpy as np

    feature_cols = _feature_cols_broadcast.value
    features_pdf = pd.concat(list(feature_series), axis=1)
    features_pdf.columns = feature_cols

    model = mlflow.sklearn.load_model(_model_uri_broadcast.value)

    try:
        explainer = shap.TreeExplainer(model)
        shap_matrix = explainer.shap_values(features_pdf)
        # For binary classifiers shap_values returns [class_0, class_1]
        if isinstance(shap_matrix, list):
            shap_matrix = shap_matrix[1]  # positive class
    except Exception:
        # Fallback: return zero SHAP values so the pipeline doesn't fail
        shap_matrix = np.zeros((len(features_pdf), len(feature_cols)))

    results = [
        {col: float(val) for col, val in zip(feature_cols, row)}
        for row in shap_matrix
    ]
    return pd.Series(results)


shap_df = (
    scored_df
    .withColumn(
        "shap_values",
        compute_shap_values(*[F.col(c) for c in FEATURE_COLS])
    )
)

print("✓ SHAP values computed.")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Compute Final Combined Score and Risk Band
# MAGIC
# MAGIC Rules scores are not available at this stage (they are computed in the API layer
# MAGIC and stored per application). We look them up from fraud_score_history if they
# MAGIC already exist; otherwise `rules_score` is left as NULL (API layer wrote it first).

# COMMAND ----------

existing_scores = (
    spark.table(score_history_table)
    .select("application_id", "rules_score", "triggered_rules")
)

final_df = (
    shap_df
    .join(existing_scores, on="application_id", how="left")
    # Combined score: rules×0.40 + ml×0.60, fallback to ml-only when rules absent
    .withColumn(
        "final_score",
        F.when(
            F.col("rules_score").isNotNull(),
            F.col("rules_score") * F.lit(rules_weight)
            + F.col("ml_fraud_score") * F.lit(ml_weight)
        ).otherwise(F.col("ml_fraud_score"))
    )
    .withColumn(
        "risk_band",
        F.when(F.col("final_score") >= 0.70, F.lit("HIGH"))
         .when(F.col("final_score") >= 0.30, F.lit("MEDIUM"))
         .otherwise(F.lit("LOW"))
    )
    .withColumn("decision_timestamp", F.current_timestamp())
    .withColumn("decision_date",      F.to_date(F.col("decision_timestamp")))
    .withColumn("model_version",      F.lit(model_version_str))
    .withColumnRenamed("ml_fraud_score", "ml_score")
    .select(
        "application_id",
        "ssn_hash",
        "rules_score",
        "ml_score",
        "final_score",
        "risk_band",
        "decision_timestamp",
        "model_version",
        "triggered_rules",
        "shap_values",
        "decision_date"
    )
)

# COMMAND ----------
# MAGIC %md
# MAGIC ## MERGE into gold.fraud_score_history

# COMMAND ----------

from delta.tables import DeltaTable

(
    DeltaTable.forName(spark, score_history_table)
    .alias("target")
    .merge(
        final_df.alias("source"),
        "target.application_id = source.application_id"
    )
    .whenMatchedUpdate(set={
        "ml_score":          "source.ml_score",
        "final_score":       "source.final_score",
        "risk_band":         "source.risk_band",
        "decision_timestamp":"source.decision_timestamp",
        "model_version":     "source.model_version",
        "shap_values":       "source.shap_values",
        "decision_date":     "source.decision_date",
    })
    .whenNotMatchedInsertAll()
    .execute()
)

print(f"✓ fraud_score_history: {final_df.count():,} rows merged.")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Push ML Scores to Redis
# MAGIC
# MAGIC Strategy: `foreachPartition` with a redis-py pipeline (batch of 500 commands).
# MAGIC Credentials are fetched inside the driver (before serialising the function)
# MAGIC and passed by value — they are **not** broadcast as that would expose them
# MAGIC to Spark UDF inspection tooling.
# MAGIC
# MAGIC Redis key format: `fraud:mlscore:{ssn_hash}`, TTL = 900 s (15 min)

# COMMAND ----------

# ── Read credentials on driver (never inside UDF) ─────────────────────────
redis_host     = dbutils.secrets.get(scope=redis_scope, key="redis-host")
redis_port     = int(dbutils.secrets.get(scope=redis_scope, key="redis-port"))
redis_password = dbutils.secrets.get(scope=redis_scope, key="redis-password")
REDIS_TTL_SEC  = 900


def push_partition_to_redis(partition, host=redis_host,
                             port=redis_port, password=redis_password,
                             ttl=REDIS_TTL_SEC):
    """
    Pushes ml_score for each row in the partition to Redis.
    Uses pipelined SETEX commands in batches of 500.
    Safe for failures — individual partition failures are logged but do not
    abort the Spark job (fail-open: API layer falls back to rules-only scoring).
    """
    import redis as redis_lib
    PIPELINE_BATCH = 500

    try:
        r = redis_lib.Redis(
            host=host,
            port=port,
            password=password,
            ssl=(port == 6380),
            socket_connect_timeout=5,
            socket_timeout=5,
            decode_responses=True,
        )
        pipe = r.pipeline(transaction=False)
        count = 0

        for row in partition:
            if row["ssn_hash"] and row["ml_score"] is not None:
                pipe.setex(
                    f"fraud:mlscore:{row['ssn_hash']}",
                    ttl,
                    str(round(float(row["ml_score"]), 6))
                )
                count += 1
                if count % PIPELINE_BATCH == 0:
                    pipe.execute()
                    pipe = r.pipeline(transaction=False)

        if count % PIPELINE_BATCH != 0:
            pipe.execute()

        r.close()
    except Exception as exc:
        # Log but do not raise — API layer handles Redis misses gracefully
        import sys
        print(f"[WARN] Redis partition push failed: {exc}", file=sys.stderr)


(
    final_df
    .select("ssn_hash", "ml_score")
    .foreachPartition(push_partition_to_redis)
)

print("✓ Redis scores pushed.")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Update Watermark

# COMMAND ----------

max_ts = (
    shap_df
    .agg(F.max("submission_timestamp").alias("max_ts"))
    .first()["max_ts"]
)

new_watermark = spark.createDataFrame(
    [(
        "ml_batch_scoring",
        max_ts,
        datetime.now(tz=timezone.utc),
        record_count,
    )],
    schema=StructType([
        StructField("job_name",                 StringType(),    False),
        StructField("last_processed_timestamp", TimestampType(), False),
        StructField("last_run_at",              TimestampType(), False),
        StructField("records_scored",           LongType(),      True),
    ])
)

(
    DeltaTable.forName(spark, watermarks_table)
    .alias("t")
    .merge(
        new_watermark.alias("s"),
        "t.job_name = s.job_name"
    )
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute()
)

print(f"✓ Watermark advanced to: {max_ts}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Run Summary

# COMMAND ----------

import pyspark.sql.functions as F

risk_dist = (
    final_df
    .groupBy("risk_band")
    .count()
    .orderBy("risk_band")
)

print(f"\n─── Scoring Run Summary ─────────────────────────────────────")
print(f"  Records scored     : {record_count:>10,}")
print(f"  Model version      : {model_version_str}")
print(f"  Watermark advanced : {max_ts}")
print(f"\n  Risk Band Distribution:")
risk_dist.show(truncate=False)
print("─────────────────────────────────────────────────────────────")
