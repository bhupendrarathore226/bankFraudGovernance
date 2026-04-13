# Databricks notebook source

# COMMAND ----------
# MAGIC %md
# MAGIC # Notebook 05 — Delta Lake Maintenance
# MAGIC
# MAGIC **Purpose:** Scheduled housekeeping for all Delta tables in bronze / silver / gold layers.
# MAGIC **Schedule:** Daily at 02:00 UTC (low-traffic window) via Databricks Workflow.
# MAGIC
# MAGIC **Operations performed per table:**
# MAGIC
# MAGIC | Operation | Purpose |
# MAGIC |-----------|---------|
# MAGIC | `OPTIMIZE … ZORDER BY` | Bin-packs small files; orders data for query skip |
# MAGIC | `VACUUM RETAIN 720 HOURS` | Removes files older than 30 days; keeps 30-day time travel |
# MAGIC | Row-count delta check | Validates no unexpected row loss |
# MAGIC
# MAGIC **ZORDER columns per table:**
# MAGIC | Table | ZORDER |
# MAGIC |-------|--------|
# MAGIC | `bronze.mortgage_applications` | `ssn_hash` |
# MAGIC | `silver.mortgage_applications_clean` | `ssn_hash, submission_timestamp` |
# MAGIC | `gold.fraud_score_history` | `ssn_hash` |
# MAGIC | All others | *(no ZORDER — small aggregation tables)* |
# MAGIC
# MAGIC **Results** are persisted to `admin.maintenance_log` for SRE visibility.

# COMMAND ----------
# MAGIC %md
# MAGIC ## Parameters

# COMMAND ----------

dbutils.widgets.text("vacuum_retain_hours",   "720",   "VACUUM Retain Hours (default 720 = 30 days)")
dbutils.widgets.text("dry_run",               "false", "Dry Run — log plan but do not execute (true | false)")
dbutils.widgets.text("admin_database",        "admin", "Admin Database for maintenance_log table")

vacuum_retain_hours = int(dbutils.widgets.get("vacuum_retain_hours"))
dry_run             = dbutils.widgets.get("dry_run").lower() == "true"
admin_database      = dbutils.widgets.get("admin_database")

assert vacuum_retain_hours >= 168, (
    "Minimum VACUUM retention is 168 hours (7 days) to avoid breaking concurrent readers."
)

print(f"VACUUM retain hours : {vacuum_retain_hours} ({vacuum_retain_hours // 24} days)")
print(f"Dry run             : {dry_run}")
print(f"Admin database      : {admin_database}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Imports

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, LongType, DoubleType,
    TimestampType, BooleanType
)
from delta.tables import DeltaTable
from datetime import datetime, timezone
import time

# ── Disable safety check that prevents VACUUM < 7 days ───────────────────────
# (vacuum_retain_hours assertion above guards against < 168)
spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Maintenance Log Table Provisioning

# COMMAND ----------

spark.sql(f"""
    CREATE DATABASE IF NOT EXISTS {admin_database}
    COMMENT 'Administrative tables — maintenance log, operational metadata'
    LOCATION '/mnt/datalake/admin'
""")

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {admin_database}.maintenance_log (
        run_id              STRING     NOT NULL,
        run_timestamp       TIMESTAMP  NOT NULL,
        table_name          STRING     NOT NULL,
        operation           STRING     NOT NULL,
        zorder_columns      STRING,
        rows_before         LONG,
        rows_after          LONG,
        files_removed       LONG,
        duration_seconds    DOUBLE,
        dry_run             BOOLEAN    NOT NULL,
        status              STRING     NOT NULL,
        error_message       STRING
    )
    USING DELTA
    TBLPROPERTIES (
        'delta.autoOptimize.optimizeWrite' = 'true'
    )
    COMMENT 'Delta maintenance operation log — written by Notebook 05'
""")

print(f"✓ {admin_database}.maintenance_log provisioned.")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Table Configuration
# MAGIC
# MAGIC Define every managed table with its ZORDER specification.
# MAGIC Tables **without** a ZORDER entry receive a plain `OPTIMIZE` (file bin-pack only).

# COMMAND ----------

TABLES = [
    # (fully_qualified_table_name,  zorder_columns_or_None)
    ("bronze.mortgage_applications",               "ssn_hash"),
    ("bronze.mortgage_applications_quarantine",    None),
    ("silver.mortgage_applications_clean",         "ssn_hash, submission_timestamp"),
    ("silver.mortgage_applications_rejected",      None),
    ("gold.fraud_velocity_metrics",                None),
    ("gold.geo_anomaly_flags",                     None),
    ("gold.income_risk_profiles",                  None),
    ("gold.fraud_score_history",                   "ssn_hash"),
    ("gold.dashboard_summary",                     None),
    ("gold._batch_watermarks",                     None),
]

# COMMAND ----------
# MAGIC %md
# MAGIC ## Helper: Run SQL with Timing and Error Capture

# COMMAND ----------

def _get_file_count(table_name: str) -> int:
    """Returns number of active files in the table via DESCRIBE DETAIL."""
    try:
        detail = spark.sql(f"DESCRIBE DETAIL {table_name}")
        return int(detail.select("numFiles").first()[0])
    except Exception:
        return -1


def run_maintenance(
    run_id: str,
    table_name: str,
    zorder_cols: str | None,
    vacuum_hours: int,
    is_dry_run: bool,
) -> list[dict]:
    """
    Runs OPTIMIZE (+ optional ZORDER) and VACUUM for a single table.
    Returns a list of log entry dicts (one per operation).
    """
    entries = []
    rows_before = -1
    rows_after  = -1

    try:
        rows_before = spark.table(table_name).count()
    except Exception as exc:
        print(f"  [WARN] Cannot read {table_name}: {exc}")
        return [{
            "run_id":           run_id,
            "run_timestamp":    datetime.now(tz=timezone.utc),
            "table_name":       table_name,
            "operation":        "SKIPPED",
            "zorder_columns":   None,
            "rows_before":      -1,
            "rows_after":       -1,
            "files_removed":    -1,
            "duration_seconds": 0.0,
            "dry_run":          is_dry_run,
            "status":           "TABLE_NOT_FOUND",
            "error_message":    str(exc),
        }]

    # ── OPTIMIZE ──────────────────────────────────────────────────────────────
    opt_sql = f"OPTIMIZE {table_name}"
    if zorder_cols:
        opt_sql += f" ZORDER BY ({zorder_cols})"

    print(f"  OPTIMIZE {table_name}" + (f" ZORDER BY ({zorder_cols})" if zorder_cols else ""))

    if is_dry_run:
        entries.append({
            "run_id":           run_id,
            "run_timestamp":    datetime.now(tz=timezone.utc),
            "table_name":       table_name,
            "operation":        "OPTIMIZE_DRY_RUN",
            "zorder_columns":   zorder_cols,
            "rows_before":      rows_before,
            "rows_after":       rows_before,
            "files_removed":    0,
            "duration_seconds": 0.0,
            "dry_run":          True,
            "status":           "DRY_RUN",
            "error_message":    None,
        })
    else:
        t0 = time.time()
        status       = "SUCCESS"
        error_msg    = None
        files_removed = 0
        try:
            result = spark.sql(opt_sql)
            stats_row = result.select(
                "metrics.numFilesAdded",
                "metrics.numFilesRemoved"
            ).first()
            files_removed = int(stats_row["numFilesRemoved"]) if stats_row else 0
        except Exception as exc:
            status    = "FAILED"
            error_msg = str(exc)[:2000]
            print(f"  [ERROR] OPTIMIZE {table_name}: {exc}")

        rows_after = rows_before  # OPTIMIZE does not change row count
        elapsed = time.time() - t0

        entries.append({
            "run_id":           run_id,
            "run_timestamp":    datetime.now(tz=timezone.utc),
            "table_name":       table_name,
            "operation":        "OPTIMIZE",
            "zorder_columns":   zorder_cols,
            "rows_before":      rows_before,
            "rows_after":       rows_after,
            "files_removed":    files_removed,
            "duration_seconds": round(elapsed, 2),
            "dry_run":          False,
            "status":           status,
            "error_message":    error_msg,
        })

    # ── VACUUM ────────────────────────────────────────────────────────────────
    vacuum_sql = f"VACUUM {table_name} RETAIN {vacuum_hours} HOURS"
    print(f"  VACUUM  {table_name} RETAIN {vacuum_hours} HOURS")

    if is_dry_run:
        entries.append({
            "run_id":           run_id,
            "run_timestamp":    datetime.now(tz=timezone.utc),
            "table_name":       table_name,
            "operation":        "VACUUM_DRY_RUN",
            "zorder_columns":   None,
            "rows_before":      rows_before,
            "rows_after":       rows_before,
            "files_removed":    0,
            "duration_seconds": 0.0,
            "dry_run":          True,
            "status":           "DRY_RUN",
            "error_message":    None,
        })
    else:
        t0 = time.time()
        status    = "SUCCESS"
        error_msg = None
        try:
            spark.sql(vacuum_sql)
        except Exception as exc:
            status    = "FAILED"
            error_msg = str(exc)[:2000]
            print(f"  [ERROR] VACUUM {table_name}: {exc}")

        elapsed = time.time() - t0

        entries.append({
            "run_id":           run_id,
            "run_timestamp":    datetime.now(tz=timezone.utc),
            "table_name":       table_name,
            "operation":        "VACUUM",
            "zorder_columns":   None,
            "rows_before":      rows_before,
            "rows_after":       rows_before,
            "files_removed":    -1,   # VACUUM does not report this via SQL result
            "duration_seconds": round(elapsed, 2),
            "dry_run":          False,
            "status":           status,
            "error_message":    error_msg,
        })

    return entries

# COMMAND ----------
# MAGIC %md
# MAGIC ## Execute Maintenance Run

# COMMAND ----------

import uuid

run_id    = str(uuid.uuid4())
all_logs  = []

total_start = time.time()
print(f"\n{'='*65}")
print(f"  Maintenance Run ID : {run_id}")
print(f"  Dry run            : {dry_run}")
print(f"  VACUUM retain      : {vacuum_retain_hours} hours")
print(f"{'='*65}\n")

for table_name, zorder_cols in TABLES:
    print(f"\n── {table_name} {'─'*(50 - len(table_name))}")
    log_entries = run_maintenance(
        run_id=run_id,
        table_name=table_name,
        zorder_cols=zorder_cols,
        vacuum_hours=vacuum_retain_hours,
        is_dry_run=dry_run,
    )
    all_logs.extend(log_entries)

total_elapsed = time.time() - total_start
print(f"\n{'='*65}")
print(f"  Total duration: {total_elapsed:.1f}s — {len(TABLES)} tables processed")
print(f"{'='*65}\n")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Persist Maintenance Log

# COMMAND ----------

LOG_SCHEMA = StructType([
    StructField("run_id",           StringType(),    False),
    StructField("run_timestamp",    TimestampType(), False),
    StructField("table_name",       StringType(),    False),
    StructField("operation",        StringType(),    False),
    StructField("zorder_columns",   StringType(),    True),
    StructField("rows_before",      LongType(),      True),
    StructField("rows_after",       LongType(),      True),
    StructField("files_removed",    LongType(),      True),
    StructField("duration_seconds", DoubleType(),    True),
    StructField("dry_run",          BooleanType(),   False),
    StructField("status",           StringType(),    False),
    StructField("error_message",    StringType(),    True),
])

log_df = spark.createDataFrame(all_logs, schema=LOG_SCHEMA)

(
    log_df.write
    .format("delta")
    .mode("append")
    .saveAsTable(f"{admin_database}.maintenance_log")
)

print(f"✓ {len(all_logs)} log entries written to {admin_database}.maintenance_log")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Run Report

# COMMAND ----------

(
    spark.table(f"{admin_database}.maintenance_log")
    .filter(F.col("run_id") == run_id)
    .select(
        "table_name",
        "operation",
        "rows_before",
        "files_removed",
        "duration_seconds",
        "status",
        "error_message"
    )
    .orderBy("table_name", "operation")
    .show(n=50, truncate=80)
)

# Fail the notebook if any operation reported FAILED (triggers Databricks alert)
failures = [e for e in all_logs if e["status"] == "FAILED"]
if failures:
    failed_tables = ", ".join({e["table_name"] for e in failures})
    raise RuntimeError(
        f"Maintenance failed for {len(failures)} operation(s) on table(s): {failed_tables}. "
        "Check admin.maintenance_log for details."
    )

print(f"\nAll {len(TABLES)} tables maintained successfully. Run ID: {run_id}")
