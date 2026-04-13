-- =============================================================================
-- Mortgage Fraud Detection — Delta Lake DDL
-- Part 3: Authoritative CREATE TABLE statements for all managed Delta tables
--
-- Layers covered:
--   bronze  — raw ingested events (Auto Loader)
--   silver  — cleansed, deduplicated, validated records
--   gold    — fraud feature tables, ML scoring history, dashboard KPIs
--   admin   — maintenance log, operational metadata
--
-- How to run:
--   Option A (Databricks SQL Editor): paste this file and execute.
--   Option B (Databricks CLI):
--     databricks fs cp sql/delta_ddl.sql dbfs:/tmp/delta_ddl.sql
--     databricks sql statement --statement "$(cat sql/delta_ddl.sql)" \
--       --warehouse-id <sql-warehouse-id>
--   Option C (Databricks Notebook): %run / spark.sql() block per statement.
--   See README Section 29 for full step-by-step instructions.
--
-- Prerequisites:
--   - ADLS Gen2 mount at /mnt/datalake/ (see README Section 27)
--   - Databricks Runtime 13.3 LTS or later (Delta 2.4+)
--   - USAGE + CREATE privileges on each database
-- =============================================================================


-- =============================================================================
-- DATABASES
-- =============================================================================

CREATE DATABASE IF NOT EXISTS bronze
  COMMENT 'Bronze layer — raw, schema-preserved mortgage application events ingested via Auto Loader'
  LOCATION '/mnt/datalake/bronze';

CREATE DATABASE IF NOT EXISTS silver
  COMMENT 'Silver layer — cleansed, deduplicated, and validated mortgage application records'
  LOCATION '/mnt/datalake/silver';

CREATE DATABASE IF NOT EXISTS gold
  COMMENT 'Gold layer — business-level fraud feature tables, ML scoring history, and dashboard KPIs'
  LOCATION '/mnt/datalake/gold';

CREATE DATABASE IF NOT EXISTS admin
  COMMENT 'Administrative layer — operational metadata, Delta maintenance logs, and audit tables'
  LOCATION '/mnt/datalake/admin';


-- =============================================================================
-- BRONZE LAYER
-- =============================================================================

-- -----------------------------------------------------------------------------
-- Table 1: bronze.mortgage_applications
-- Primary landing table for all mortgage application events from Event Hub.
-- Schema enforcement is implicitly active via Delta; new columns are added via
-- schemaEvolutionMode = addNewColumns in Auto Loader (Notebook 01).
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS bronze.mortgage_applications
(
    application_id          STRING    NOT NULL
        COMMENT 'Unique identifier for the mortgage application (UUID); set by the originating system and carried through all downstream tables',
    ssn_hash                STRING    NOT NULL
        COMMENT 'HMAC-SHA256 hash of the applicant Social Security Number — the raw SSN must never be stored or logged',
    applicant_name          STRING
        COMMENT 'Full name of the primary applicant as provided in the raw event payload; not normalised at this layer',
    income                  DOUBLE
        COMMENT 'Declared annual income of the applicant in USD; may be NULL or out-of-range at bronze — validated in silver',
    property_address        STRING
        COMMENT 'Full street address of the property being mortgaged; not normalised at this layer',
    loan_amount             DOUBLE
        COMMENT 'Requested mortgage loan amount in USD; may be NULL or out-of-range at bronze — validated in silver',
    submission_timestamp    TIMESTAMP
        COMMENT 'ISO-8601 timestamp when the application was submitted by the applicant; sourced directly from the event payload',
    geo_lat                 DOUBLE
        COMMENT 'GPS latitude of the applicant at submission time (WGS-84 decimal degrees, expected range -90 to 90); not validated at this layer',
    geo_lng                 DOUBLE
        COMMENT 'GPS longitude of the applicant at submission time (WGS-84 decimal degrees, expected range -180 to 180); not validated at this layer',
    raw_payload             STRING
        COMMENT 'Full original JSON string of the Event Hub message preserved verbatim; used for reprocessing and debugging without re-reading the source',
    _ingestion_timestamp    TIMESTAMP NOT NULL
        COMMENT 'UTC wall-clock timestamp when Auto Loader wrote this record into the bronze table (system metadata, not application data)',
    _source_topic           STRING
        COMMENT 'Name of the Event Hub / Kafka topic this record was read from; used for multi-topic fan-in traceability',
    _kafka_offset           BIGINT
        COMMENT 'Kafka partition offset of the source message for point-in-time replay; set to -1 when ingested from Event Hub Capture files rather than direct Kafka',
    ingestion_date          DATE      NOT NULL
        COMMENT 'Partition column: DATE(_ingestion_timestamp). Used for partition pruning, housekeeping queries, and VACUUM targeting'
)
USING DELTA
PARTITIONED BY (ingestion_date)
TBLPROPERTIES (
    'delta.enableChangeDataFeed'        = 'true',   -- enables CDF for downstream silver streaming reads
    'delta.autoOptimize.optimizeWrite'  = 'true',   -- coalesces small files on write
    'delta.autoOptimize.autoCompact'    = 'true',   -- background compaction after writes
    'delta.minReaderVersion'            = '2',       -- required by CDF readers
    'delta.minWriterVersion'            = '4'        -- required to write CDF entries
)
COMMENT 'Bronze landing table for raw mortgage application events. Ingested via Auto Loader (cloudFiles) in Notebook 01. Malformed records that fail structural checks are routed to bronze.mortgage_applications_quarantine instead of this table. Schema evolution (addNewColumns) is active.';


-- -----------------------------------------------------------------------------
-- Table 2: bronze.mortgage_applications_quarantine
-- Holds records that failed structural checks in the foreachBatch routing
-- function (Notebook 01). Retained indefinitely for SRE investigation and
-- potential reprocessing after upstream fixes.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS bronze.mortgage_applications_quarantine
(
    application_id          STRING
        COMMENT 'Application identifier extracted from the raw payload; may be NULL if the required field was absent or unparseable',
    ssn_hash                STRING
        COMMENT 'SSN hash from raw payload; may be NULL, empty, or malformed',
    applicant_name          STRING
        COMMENT 'Applicant name from raw payload; may be NULL',
    income                  DOUBLE
        COMMENT 'Income value from raw payload; may be NULL or non-numeric (parsed best-effort)',
    property_address        STRING
        COMMENT 'Property address from raw payload; may be NULL',
    loan_amount             DOUBLE
        COMMENT 'Loan amount from raw payload; may be NULL or non-numeric (parsed best-effort)',
    submission_timestamp    TIMESTAMP
        COMMENT 'Submission timestamp from raw payload; may be NULL or unparseable',
    geo_lat                 DOUBLE
        COMMENT 'Latitude from raw payload; may be NULL, NaN, or outside the valid -90..90 range',
    geo_lng                 DOUBLE
        COMMENT 'Longitude from raw payload; may be NULL, NaN, or outside the valid -180..180 range',
    raw_payload             STRING
        COMMENT 'Full original JSON payload preserved verbatim; primary input for reprocessing after root-cause resolution',
    quarantine_reason       STRING    NOT NULL
        COMMENT 'Short symbolic reason code describing why this record was quarantined (e.g. NULL_APPLICATION_ID, MISSING_SSN_HASH, UNPARSEABLE_TIMESTAMP)',
    _quarantine_timestamp   TIMESTAMP NOT NULL
        COMMENT 'UTC timestamp when this record was written to the quarantine table by the foreachBatch routing function',
    _ingestion_timestamp    TIMESTAMP
        COMMENT 'UTC timestamp of the Auto Loader batch that produced this record — carried for traceability with the parent bronze batch',
    _source_topic           STRING
        COMMENT 'Source Event Hub / Kafka topic name carried from the Auto Loader reading context',
    _batch_id               STRING
        COMMENT 'Streaming micro-batch ID from the foreachBatch callback; links quarantined records to the specific Spark batch for reprocessing'
)
USING DELTA
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite'  = 'true',
    'delta.autoOptimize.autoCompact'    = 'true'
)
COMMENT 'Quarantine table for bronze records that failed structural validation in the Auto Loader foreachBatch routing function. Retained indefinitely. No partitioning applied — expected low volume. Query quarantine_reason to identify upstream producer issues.';


-- =============================================================================
-- SILVER LAYER
-- =============================================================================

-- -----------------------------------------------------------------------------
-- Table 3: silver.mortgage_applications_clean
-- Authoritative deduplicated, validated record store.
-- Populated via MERGE INTO from bronze CDF stream (Notebook 02).
-- Deduplication key: (ssn_hash, property_address_hash, submission_date).
-- Keeps the row with the latest submission_timestamp per key.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS silver.mortgage_applications_clean
(
    application_id          STRING    NOT NULL
        COMMENT 'Business primary key unique per mortgage application; matches bronze.application_id',
    ssn_hash                STRING    NOT NULL
        COMMENT 'HMAC-SHA256 hash of the applicant SSN; component of the deduplication key and foreign key to all gold feature tables',
    applicant_name          STRING
        COMMENT 'Applicant full name after silver normalisation: title-cased (initcap) and whitespace-trimmed',
    income                  DOUBLE
        COMMENT 'Validated annual income; guaranteed to be in range 10,000–10,000,000 USD at this layer',
    property_address        STRING
        COMMENT 'Normalised property address: lower-cased, leading/trailing whitespace trimmed, consecutive whitespace collapsed to a single space',
    property_address_hash   STRING
        COMMENT 'SHA-256 hash of the normalised property_address; second component of the deduplication key — avoids case/whitespace duplicates',
    loan_amount             DOUBLE
        COMMENT 'Validated loan amount; guaranteed to be in range 50,000–5,000,000 USD at this layer',
    loan_to_income_ratio    DOUBLE
        COMMENT 'Derived column: loan_amount / income. NULL when income = 0 to prevent division-by-zero. Used directly as an ML feature.',
    submission_timestamp    TIMESTAMP
        COMMENT 'Original submission timestamp from the applicant event; preserved from bronze without modification',
    submission_date         DATE
        COMMENT 'Derived: DATE(submission_timestamp). Third component of the deduplication key; groups same-day re-submissions by the same applicant at the same address',
    submission_year         INT
        COMMENT 'Derived: YEAR(submission_timestamp). First partition column — enables monthly partition pruning for range scans',
    submission_month        INT
        COMMENT 'Derived: MONTH(submission_timestamp). Second partition column — combined with submission_year for monthly partitioning',
    geo_lat                 DOUBLE
        COMMENT 'GPS latitude validated to be in range -90..90; NULL values and out-of-range values are rejected to the silver_rejected table',
    geo_lng                 DOUBLE
        COMMENT 'GPS longitude validated to be in range -180..180; NULL values and out-of-range values are rejected to the silver_rejected table',
    raw_payload             STRING
        COMMENT 'Original JSON payload carried forward from bronze for end-to-end lineage and reprocessing capability',
    _ingestion_timestamp    TIMESTAMP
        COMMENT 'Bronze ingestion timestamp carried forward for lineage; indicates when the event first landed in the data lake',
    _source_topic           STRING
        COMMENT 'Source topic name carried forward from bronze for multi-topic environment traceability',
    _last_updated           TIMESTAMP NOT NULL
        COMMENT 'UTC timestamp of the most recent MERGE INTO operation that wrote or updated this row; set to CURRENT_TIMESTAMP() on every upsert'
)
USING DELTA
PARTITIONED BY (submission_year, submission_month)
TBLPROPERTIES (
    'delta.enableChangeDataFeed'        = 'true',   -- CDF enables downstream gold notebook to read only changes
    'delta.autoOptimize.optimizeWrite'  = 'true',   -- coalesces small MERGE output files
    'delta.autoOptimize.autoCompact'    = 'true',   -- background file compaction
    'delta.minReaderVersion'            = '2',
    'delta.minWriterVersion'            = '4'
)
COMMENT 'Silver authoritative cleansed table. Records must pass income, loan amount, and geo bounds validation. Deduplication key (ssn_hash, property_address_hash, submission_date) retains the record with the latest submission_timestamp via MERGE INTO. Partitioned by submission_year and submission_month for time-range query efficiency.';


-- -----------------------------------------------------------------------------
-- Table 4: silver.mortgage_applications_rejected
-- Append-only store for all records rejected by silver validation rules.
-- Never modified after insert — provides an immutable audit trail.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS silver.mortgage_applications_rejected
(
    application_id          STRING
        COMMENT 'Application identifier from the bronze record; may be valid even if other fields fail validation',
    ssn_hash                STRING
        COMMENT 'SSN hash from the bronze record',
    applicant_name          STRING
        COMMENT 'Applicant name from the bronze record before normalisation',
    income                  DOUBLE
        COMMENT 'Raw income value that triggered INCOME_OUT_OF_RANGE or NULL_OR_ZERO_INCOME validation failures',
    property_address        STRING
        COMMENT 'Raw property address from the bronze record',
    loan_amount             DOUBLE
        COMMENT 'Raw loan amount that triggered LOAN_AMOUNT_OUT_OF_RANGE or NULL_LOAN_AMOUNT validation failures',
    submission_timestamp    TIMESTAMP
        COMMENT 'Submission timestamp from the bronze record',
    geo_lat                 DOUBLE
        COMMENT 'Raw latitude value that may be outside the valid -90..90 range',
    geo_lng                 DOUBLE
        COMMENT 'Raw longitude value that may be outside the valid -180..180 range',
    raw_payload             STRING
        COMMENT 'Full original JSON payload preserved for investigation and reprocessing once the upstream data quality issue is resolved',
    validation_errors       ARRAY<STRING> NOT NULL
        COMMENT 'Array of all validation rule codes that fired for this record (e.g. [INCOME_OUT_OF_RANGE, GEO_LAT_OUT_OF_RANGE]). May contain multiple entries when more than one rule failed.',
    rejection_reason        STRING        NOT NULL
        COMMENT 'Human-readable concatenation of validation_errors joined by "; " — convenient for SQL GROUP BY and ad-hoc ops queries',
    _rejection_timestamp    TIMESTAMP     NOT NULL
        COMMENT 'UTC timestamp when this record was appended to the rejected table by the silver foreachBatch function',
    _source_batch_id        STRING
        COMMENT 'CDF streaming micro-batch ID from the Notebook 02 foreachBatch callback; links rejected records to the specific batch for replay'
)
USING DELTA
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite'  = 'true',
    'delta.autoOptimize.autoCompact'    = 'true'
)
COMMENT 'Silver rejection table. Append-only — records are never modified after insert. Holds records that failed one or more silver validation rules. Retained indefinitely for data quality reporting, compliance audits, and potential reprocessing. Query rejection_reason or EXPLODE(validation_errors) for upstream root-cause analysis.';


-- =============================================================================
-- GOLD LAYER
-- =============================================================================

-- -----------------------------------------------------------------------------
-- Table 5: gold.fraud_velocity_metrics
-- Rolling window application frequency signals per applicant.
-- MERGE-based upsert; ZORDER BY ssn_hash after notebook run.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS gold.fraud_velocity_metrics
(
    application_id          STRING    NOT NULL
        COMMENT 'Business primary key matching silver.mortgage_applications_clean.application_id',
    ssn_hash                STRING    NOT NULL
        COMMENT 'Hashed SSN used to group and identify applicant across multiple applications; also used by the .NET API to look up velocity data',
    submission_timestamp    TIMESTAMP NOT NULL
        COMMENT 'Application submission time; serves as the anchor point for all rolling window calculations in rangeBetween windows',
    app_count_10min         BIGINT
        COMMENT 'Count of distinct applications by this ssn_hash in the 600-second (10-minute) window ending at submission_timestamp (inclusive both ends)',
    app_count_1hr           BIGINT
        COMMENT 'Count of distinct applications by this ssn_hash in the 3,600-second (1-hour) window ending at submission_timestamp (inclusive both ends)',
    app_count_24hr          BIGINT
        COMMENT 'Count of distinct applications by this ssn_hash in the 86,400-second (24-hour) window ending at submission_timestamp (inclusive both ends)',
    velocity_flag           BOOLEAN
        COMMENT 'TRUE when app_count_10min > 3; directly maps to the VelocityCheck fraud rule threshold in the .NET Application layer (src/Application/FraudRules/Rules/VelocityCheckRule.cs)',
    computed_at             TIMESTAMP NOT NULL
        COMMENT 'UTC timestamp when this row was last computed or refreshed by notebook 03_gold_aggregation.py'
)
USING DELTA
TBLPROPERTIES (
    'delta.enableChangeDataFeed'        = 'true',
    'delta.autoOptimize.optimizeWrite'  = 'true',
    'delta.autoOptimize.autoCompact'    = 'true',
    'delta.minReaderVersion'            = '2',
    'delta.minWriterVersion'            = '4'
)
COMMENT 'Fraud velocity feature table. Counts mortgage applications per applicant (ssn_hash) over 10-min, 1-hr, and 24-hr sliding windows using PySpark Window.rangeBetween. Consumed by (1) the .NET API DatabricksSqlClient for real-time rule enrichment, and (2) notebook 04 as ML model input features. ZORDER BY ssn_hash recommended after each OPTIMIZE run.';


-- -----------------------------------------------------------------------------
-- Table 6: gold.geo_anomaly_flags
-- Haversine-distance impossible travel detection per applicant.
-- MERGE-based upsert; ZORDER BY ssn_hash after notebook run.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS gold.geo_anomaly_flags
(
    application_id          STRING    NOT NULL
        COMMENT 'Business primary key matching silver.mortgage_applications_clean.application_id',
    ssn_hash                STRING    NOT NULL
        COMMENT 'Hashed SSN; used to order consecutive applications per applicant for lag-based distance computation',
    submission_timestamp    TIMESTAMP NOT NULL
        COMMENT 'Timestamp of this application; used to compute hours_since_prev and to order the lag window',
    geo_lat                 DOUBLE
        COMMENT 'GPS latitude of the applicant at the time of this submission (validated range -90..90, sourced from silver)',
    geo_lng                 DOUBLE
        COMMENT 'GPS longitude of the applicant at the time of this submission (validated range -180..180, sourced from silver)',
    prev_lat                DOUBLE
        COMMENT 'GPS latitude from the immediately preceding application by the same ssn_hash (LAG over submission_timestamp order); NULL for the first application by this applicant',
    prev_lng                DOUBLE
        COMMENT 'GPS longitude from the immediately preceding application by the same ssn_hash (LAG over submission_timestamp order); NULL for the first application by this applicant',
    distance_km             DOUBLE
        COMMENT 'Haversine great-circle distance in kilometres between (geo_lat, geo_lng) and (prev_lat, prev_lng); NULL when previous location is unavailable',
    geo_anomaly             BOOLEAN
        COMMENT 'TRUE when ALL of: (1) prev_lat IS NOT NULL, (2) hours_since_prev <= 2.0, (3) distance_km > 500.0. Directly maps to the GeoAnomalyCheck fraud rule threshold in src/Application/FraudRules/Rules/GeoAnomalyCheckRule.cs',
    hours_since_prev        DOUBLE
        COMMENT 'Elapsed wall-clock hours between this application and the immediately preceding one by the same ssn_hash; NULL for first application. Computed as (submission_timestamp - prev_timestamp) / 3600.',
    computed_at             TIMESTAMP NOT NULL
        COMMENT 'UTC timestamp when this row was last computed or refreshed by notebook 03_gold_aggregation.py'
)
USING DELTA
TBLPROPERTIES (
    'delta.enableChangeDataFeed'        = 'true',
    'delta.autoOptimize.optimizeWrite'  = 'true',
    'delta.autoOptimize.autoCompact'    = 'true',
    'delta.minReaderVersion'            = '2',
    'delta.minWriterVersion'            = '4'
)
COMMENT 'Geographic anomaly feature table. Detects impossible travel: displacement > 500 km between consecutive applications by the same applicant within a 2-hour window. Haversine UDF is computed in PySpark notebook 03. ZORDER BY ssn_hash recommended. Consumed by the .NET API layer and ML batch scoring notebook as a fraud feature.';


-- -----------------------------------------------------------------------------
-- Table 7: gold.income_risk_profiles
-- Loan-to-income ratio percentile profiles grouped by risk band.
-- Three rows only (HIGH / MEDIUM / LOW); MERGE-based upsert.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS gold.income_risk_profiles
(
    risk_band               STRING    NOT NULL
        COMMENT 'Inferred risk tier: HIGH when loan_to_income_ratio > 10, MEDIUM when 5 < ratio <= 10, LOW when ratio <= 5. This is the primary key (three rows total).',
    application_count       BIGINT
        COMMENT 'Total count of silver applications assigned to this risk band in the most recent computation window',
    anomaly_count           BIGINT
        COMMENT 'Count of applications with loan_to_income_ratio > 10 (the IncomeAnomaly threshold from IncomeAnomalyCheckRule.cs) within this risk band',
    avg_loan_to_income      DOUBLE
        COMMENT 'Arithmetic mean of loan_to_income_ratio for all applications in this risk band',
    p25_loan_to_income      DOUBLE
        COMMENT '25th percentile of loan_to_income_ratio computed via Spark percentile_approx with default relative accuracy 10,000',
    p50_loan_to_income      DOUBLE
        COMMENT '50th percentile (median) of loan_to_income_ratio; benchmark for typical borrower profile in this band',
    p75_loan_to_income      DOUBLE
        COMMENT '75th percentile of loan_to_income_ratio',
    p95_loan_to_income      DOUBLE
        COMMENT '95th percentile of loan_to_income_ratio; indicates the extreme tail of high-ratio applications for risk calibration',
    computed_at             TIMESTAMP NOT NULL
        COMMENT 'UTC timestamp when this row was last refreshed by notebook 03_gold_aggregation.py'
)
USING DELTA
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite'  = 'true',
    'delta.autoOptimize.autoCompact'    = 'true'
)
COMMENT 'Income risk profile aggregations. Three rows — one per risk band (HIGH, MEDIUM, LOW). Refreshed on each Gold Aggregation notebook run. Consumed by operations dashboards and risk calibration workflows. Not partitioned due to small fixed size.';


-- -----------------------------------------------------------------------------
-- Table 8: gold.fraud_score_history
-- Central fraud scoring record. Written in two phases:
--   Phase 1: rules_score + triggered_rules populated by .NET Outbox relay.
--   Phase 2: ml_score + shap_values + final_score by Notebook 04.
-- Partitioned by (risk_band, decision_date); ZORDER BY ssn_hash.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS gold.fraud_score_history
(
    application_id          STRING    NOT NULL
        COMMENT 'Business primary key unique per mortgage application; matches silver.mortgage_applications_clean.application_id',
    ssn_hash                STRING    NOT NULL
        COMMENT 'Hashed SSN of the applicant. ZORDER target — enables fast point queries by applicant (e.g. get all fraud scores for a specific SSN hash)',
    rules_score             DOUBLE
        COMMENT 'Normalised fraud score in range [0.0, 1.0] produced by the .NET real-time rules engine (CombinedRiskScorer, rules contribution). Written by the Outbox relay or API response path. NULL until the .NET API has processed the application.',
    ml_score                DOUBLE
        COMMENT 'Normalised fraud score in range [0.0, 1.0] produced by the MLflow model (models:/MortgageFraudDetector/Production). Written by notebook 04. NULL until the next ML batch run executes after application arrival.',
    final_score             DOUBLE
        COMMENT 'Combined weighted score: rules_score * 0.40 + ml_score * 0.60. Falls back to ml_score alone (100% weight) when rules_score is NULL. Used to derive risk_band.',
    risk_band               STRING
        COMMENT 'Derived risk tier based on final_score: HIGH (>= 0.70), MEDIUM (0.30–0.69), LOW (< 0.30). First partition column. NULL until notebook 04 has computed final_score.',
    decision_timestamp      TIMESTAMP
        COMMENT 'UTC timestamp when the combined scoring decision was computed by notebook 04_ml_batch_scoring.py',
    model_version           STRING
        COMMENT 'Fully qualified MLflow model version string used for this scoring run (e.g. MortgageFraudDetector/v7). Enables model comparison and rollback impact analysis.',
    triggered_rules         ARRAY<STRING>
        COMMENT 'Array of fraud rule names that fired during real-time evaluation (e.g. [VelocityCheck, GeoAnomalyCheck]). Written by the .NET API via the Outbox relay. NULL until the API has processed the application.',
    shap_values             MAP<STRING, DOUBLE>
        COMMENT 'Per-feature SHAP contribution values as a feature_name → shap_value map. Computed via shap.TreeExplainer in notebook 04 pandas_udf. Enables model explainability for compliance reviews and adverse action notices.',
    decision_date           DATE
        COMMENT 'Derived: DATE(decision_timestamp). Second partition column alongside risk_band — enables date-range partition pruning for compliance queries.'
)
USING DELTA
PARTITIONED BY (risk_band, decision_date)
TBLPROPERTIES (
    'delta.enableChangeDataFeed'        = 'true',   -- downstream audit pipelines can read scoring changes
    'delta.autoOptimize.optimizeWrite'  = 'true',
    'delta.autoOptimize.autoCompact'    = 'true',
    'delta.minReaderVersion'            = '2',
    'delta.minWriterVersion'            = '4'
)
COMMENT 'Central fraud scoring history table. Population is split across two paths: (1) rules_score and triggered_rules written by the .NET API Outbox relay via the Databricks SQL REST endpoint; (2) ml_score, final_score, risk_band, shap_values written by notebook 04_ml_batch_scoring.py via MERGE INTO. Partitioned by (risk_band, decision_date) with ZORDER BY ssn_hash.';

-- Apply ZORDER after table creation (DDL-level OPTIMIZE not supported inline)
-- OPTIMIZE gold.fraud_score_history ZORDER BY (ssn_hash);


-- -----------------------------------------------------------------------------
-- Table 9: gold.dashboard_summary
-- Single-row KPI snapshot refreshed every notebook run.
-- TRUNCATE + INSERT — no partitioning needed.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS gold.dashboard_summary
(
    summary_timestamp       TIMESTAMP NOT NULL
        COMMENT 'UTC wall-clock timestamp when this summary row was computed by notebook 03. The table is truncated and reloaded on every run — one row exists at any given time.',
    apps_today              BIGINT
        COMMENT 'Count of applications in silver.mortgage_applications_clean where DATE(submission_timestamp) = CURRENT_DATE()',
    apps_this_week          BIGINT
        COMMENT 'Count of applications submitted in the current ISO calendar week starting Monday (DATE_TRUNC("week", CURRENT_DATE()))',
    apps_this_month         BIGINT
        COMMENT 'Count of applications submitted in the current calendar month (DATE_TRUNC("month", CURRENT_DATE()))',
    high_risk_count         BIGINT
        COMMENT 'Count of gold.fraud_score_history rows where risk_band = HIGH; reflects scored applications only',
    medium_risk_count       BIGINT
        COMMENT 'Count of gold.fraud_score_history rows where risk_band = MEDIUM; reflects scored applications only',
    low_risk_count          BIGINT
        COMMENT 'Count of gold.fraud_score_history rows where risk_band = LOW; reflects scored applications only',
    pending_review_count    BIGINT
        COMMENT 'Count of silver applications with no matching row in gold.fraud_score_history (not yet scored by notebook 04); indicates ML batch lag',
    avg_ml_score            DOUBLE
        COMMENT 'Arithmetic mean of ml_score across all non-NULL rows in gold.fraud_score_history; global model score baseline indicator',
    avg_rules_score         DOUBLE
        COMMENT 'Arithmetic mean of rules_score across all non-NULL rows in gold.fraud_score_history; global rule engine score baseline indicator'
)
USING DELTA
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite'  = 'true',
    'delta.autoOptimize.autoCompact'    = 'true'
)
COMMENT 'Dashboard KPI snapshot. Fully refreshed (TRUNCATE + INSERT) on every Gold Aggregation notebook run. Intended as a fast single-row read for monitoring dashboards. Not a source of truth — use the underlying silver and gold tables for precise counts.';


-- -----------------------------------------------------------------------------
-- Table 10: gold._batch_watermarks
-- Per-job watermark tracking for incremental batch notebooks.
-- One row per job_name; MERGE INTO on each successful run.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS gold._batch_watermarks
(
    job_name                    STRING    NOT NULL
        COMMENT 'Logical name of the incremental batch job that owns this watermark row (e.g. ml_batch_scoring). Acts as the primary key.',
    last_processed_timestamp    TIMESTAMP NOT NULL
        COMMENT 'MAX(submission_timestamp) of all records processed by the most recent successful run of this job. The next run filters silver records with submission_timestamp > this value, preventing re-scoring.',
    last_run_at                 TIMESTAMP NOT NULL
        COMMENT 'UTC wall-clock timestamp when the job last completed successfully and committed this watermark update',
    records_scored              BIGINT
        COMMENT 'Count of records processed in the most recent run; useful for throughput monitoring and detecting anomalies such as unexpectedly low batch sizes'
)
USING DELTA
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite'  = 'true'
)
COMMENT 'Watermark tracking table for incremental batch notebooks. One row per logical job_name. Prevents reprocessing of already-scored records across notebook runs. Updated via MERGE INTO atomically at the end of each successful scoring run. Not partitioned — always three or fewer rows.';


-- =============================================================================
-- ADMIN LAYER
-- =============================================================================

-- -----------------------------------------------------------------------------
-- Table 11: admin.maintenance_log
-- Append-only log of every OPTIMIZE and VACUUM operation executed by
-- notebook 05_delta_maintenance.py. One row per table per operation per run.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS admin.maintenance_log
(
    run_id              STRING    NOT NULL
        COMMENT 'UUID generated once at the start of each maintenance notebook execution; groups all OPTIMIZE and VACUUM entries from a single run for easy filtering',
    run_timestamp       TIMESTAMP NOT NULL
        COMMENT 'UTC timestamp when this specific log entry was written; individual operations within a run have distinct timestamps',
    table_name          STRING    NOT NULL
        COMMENT 'Fully qualified Delta table name (database.table_name) on which the operation was performed',
    operation           STRING    NOT NULL
        COMMENT 'Type of operation: OPTIMIZE (file compaction), VACUUM (file deletion), OPTIMIZE_DRY_RUN, VACUUM_DRY_RUN, or SKIPPED (table was not accessible)',
    zorder_columns      STRING
        COMMENT 'Comma-separated list of columns passed to ZORDER BY clause (e.g. ssn_hash or ssn_hash, submission_timestamp); NULL for plain compaction runs or VACUUM operations',
    rows_before         BIGINT
        COMMENT 'Row count of the table immediately before the operation; collected via spark.table(name).count(). Set to -1 if the table could not be reached.',
    rows_after          BIGINT
        COMMENT 'Row count of the table after the operation; equals rows_before for both OPTIMIZE and VACUUM because neither operation modifies row count',
    files_removed       BIGINT
        COMMENT 'Number of Delta Parquet files removed by the OPTIMIZE operation as reported in metrics.numFilesRemoved; set to -1 for VACUUM (metric not surfaced via SQL) and on failures',
    duration_seconds    DOUBLE
        COMMENT 'Wall-clock duration of the operation in seconds measured on the Databricks driver node using Python time.time(); includes Spark job scheduling overhead',
    dry_run             BOOLEAN   NOT NULL
        COMMENT 'TRUE when the maintenance notebook was invoked with the dry_run=true widget: the operation was planned and logged but not executed against the Delta table',
    status              STRING    NOT NULL
        COMMENT 'Outcome of the operation: SUCCESS (completed without error), FAILED (exception was caught; see error_message), DRY_RUN (not executed), TABLE_NOT_FOUND (table missing at runtime)',
    error_message       STRING
        COMMENT 'Captured exception message when status = FAILED; truncated to 2,000 characters. NULL on all non-failure statuses.'
)
USING DELTA
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite'  = 'true',
    'delta.autoOptimize.autoCompact'    = 'true'
)
COMMENT 'Delta maintenance operation log. Append-only — one row per table per operation per run. Written by notebook 05_delta_maintenance.py. Query by run_id to review a full maintenance window; query by table_name + status to monitor OPTIMIZE/VACUUM health trends. Retained indefinitely for compliance and capacity planning.';


-- =============================================================================
-- POST-DDL INDEX / ZORDER HINTS
-- Run these after table creation and initial data load.
-- =============================================================================

-- OPTIMIZE gold.fraud_score_history    ZORDER BY (ssn_hash);
-- OPTIMIZE gold.fraud_velocity_metrics ZORDER BY (ssn_hash);
-- OPTIMIZE gold.geo_anomaly_flags      ZORDER BY (ssn_hash);
-- OPTIMIZE bronze.mortgage_applications ZORDER BY (ssn_hash);
-- OPTIMIZE silver.mortgage_applications_clean ZORDER BY (ssn_hash, submission_timestamp);
