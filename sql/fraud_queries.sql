-- =============================================================================
-- Mortgage Fraud Detection — Production Fraud Detection SQL Queries
-- Part 4: Databricks SQL dialect
--
-- All queries run against the Gold / Silver tables created by delta_ddl.sql.
-- Source tables:
--   silver.mortgage_applications_clean   — validated, deduplicated applications
--   gold.fraud_velocity_metrics          — rolling window app-count signals
--   gold.geo_anomaly_flags               — Haversine distance anomaly flags
--   gold.fraud_score_history             — ML scores, rules scores, SHAP values
--
-- Variable declarations use Databricks SQL DECLARE syntax (Runtime 13.3+).
-- To parameterise from the SQL Editor UI, replace DECLARE blocks with
-- Databricks "Query Parameters" ({{param}} syntax) as noted per query.
-- =============================================================================


-- =============================================================================
-- Q1: DUPLICATE SSN DETECTION
-- Find every ssn_hash that submitted applications to more than one distinct
-- property address within the last 30 days.
-- Fraud signal: same applicant pursuing multiple properties simultaneously
-- may indicate identity fraud or straw-buyer activity.
--
-- Indexed columns used: ssn_hash (ZORDER), submission_date (partition prune)
-- Estimated cost: medium — full scan within the rolling 30-day partition range
-- =============================================================================

-- ── Parameters ───────────────────────────────────────────────────────────────
DECLARE OR REPLACE VARIABLE v_lookback_days INT DEFAULT 30;

-- ── Query ─────────────────────────────────────────────────────────────────────
WITH recent_applications AS (
    SELECT
        ssn_hash,
        property_address_hash,
        property_address,
        submission_date,
        application_id,
        income,
        loan_amount,
        loan_to_income_ratio,
        submission_timestamp
    FROM silver.mortgage_applications_clean
    WHERE submission_date >= CURRENT_DATE() - MAKE_INTERVAL(0, 0, v_lookback_days)
),
address_counts AS (
    SELECT
        ssn_hash,
        COUNT(DISTINCT property_address_hash)   AS distinct_address_count,
        COUNT(*)                                AS total_applications,
        MIN(submission_timestamp)               AS first_seen,
        MAX(submission_timestamp)               AS last_seen,
        -- Collect up to 10 distinct addresses for ops review
        COLLECT_SET(property_address)           AS property_addresses,
        COLLECT_SET(application_id)             AS application_ids
    FROM recent_applications
    GROUP BY ssn_hash
    HAVING COUNT(DISTINCT property_address_hash) > 1
)
SELECT
    ac.ssn_hash,
    ac.distinct_address_count,
    ac.total_applications,
    ac.first_seen,
    ac.last_seen,
    DATEDIFF(ac.last_seen, ac.first_seen)       AS days_active,
    ac.property_addresses,
    ac.application_ids,
    -- Attach the most recent application's financial profile for triage
    ra.income                                   AS latest_income,
    ra.loan_amount                              AS latest_loan_amount,
    ra.loan_to_income_ratio                     AS latest_lti_ratio
FROM address_counts ac
INNER JOIN (
    -- Most recent application per ssn_hash
    SELECT ssn_hash, income, loan_amount, loan_to_income_ratio,
           ROW_NUMBER() OVER (PARTITION BY ssn_hash ORDER BY submission_timestamp DESC) AS rn
    FROM recent_applications
) ra ON ra.ssn_hash = ac.ssn_hash AND ra.rn = 1
ORDER BY ac.distinct_address_count DESC, ac.total_applications DESC;


-- =============================================================================
-- Q2: VELOCITY ANOMALIES — ROLLING 10-MINUTE WINDOW
-- Identify all applications that fall within a burst of more than 3 submissions
-- by the same ssn_hash in any rolling 10-minute window.
-- Uses a timestamp-based RANGE window directly on silver for full accuracy;
-- cross-references gold.fraud_velocity_metrics for the pre-computed flag.
--
-- Window spec: RANGE BETWEEN INTERVAL 10 MINUTES PRECEDING AND CURRENT ROW
-- This is a native Databricks SQL interval-based window — no epoch cast needed.
-- =============================================================================

DECLARE OR REPLACE VARIABLE v_velocity_lookback_days  INT     DEFAULT 7;
DECLARE OR REPLACE VARIABLE v_velocity_threshold       INT     DEFAULT 3;

WITH windowed AS (
    SELECT
        application_id,
        ssn_hash,
        submission_timestamp,
        income,
        loan_amount,
        property_address,
        -- Count all applications by this applicant in the preceding 10 minutes
        COUNT(*) OVER (
            PARTITION BY ssn_hash
            ORDER BY submission_timestamp
            RANGE BETWEEN INTERVAL 10 MINUTES PRECEDING AND CURRENT ROW
        ) AS apps_in_10min_window,
        -- Additional windows for context
        COUNT(*) OVER (
            PARTITION BY ssn_hash
            ORDER BY submission_timestamp
            RANGE BETWEEN INTERVAL 1 HOUR PRECEDING AND CURRENT ROW
        ) AS apps_in_1hr_window,
        COUNT(*) OVER (
            PARTITION BY ssn_hash
            ORDER BY submission_timestamp
            RANGE BETWEEN INTERVAL 24 HOURS PRECEDING AND CURRENT ROW
        ) AS apps_in_24hr_window,
        -- Identify the start of each burst window
        MIN(submission_timestamp) OVER (
            PARTITION BY ssn_hash
            ORDER BY submission_timestamp
            RANGE BETWEEN INTERVAL 10 MINUTES PRECEDING AND CURRENT ROW
        ) AS burst_window_start
    FROM silver.mortgage_applications_clean
    WHERE submission_date >= CURRENT_DATE() - MAKE_INTERVAL(0, 0, v_velocity_lookback_days)
)
SELECT
    w.application_id,
    w.ssn_hash,
    w.submission_timestamp,
    w.apps_in_10min_window,
    w.apps_in_1hr_window,
    w.apps_in_24hr_window,
    w.burst_window_start,
    DATEDIFF(SECOND, w.burst_window_start, w.submission_timestamp) AS seconds_into_burst,
    w.income,
    w.loan_amount,
    w.property_address,
    -- Join pre-computed gold flag for correlation with ML pipeline
    vm.velocity_flag                       AS gold_velocity_flag,
    vm.computed_at                         AS gold_computed_at
FROM windowed w
LEFT JOIN gold.fraud_velocity_metrics vm
    ON vm.application_id = w.application_id
WHERE w.apps_in_10min_window > v_velocity_threshold
ORDER BY w.ssn_hash, w.submission_timestamp;


-- =============================================================================
-- Q3: GEO ANOMALY DETECTION — IMPOSSIBLE TRAVEL
-- Applicants with two submissions originating from locations more than 500 km
-- apart within a 2-hour window. Uses the gold.geo_anomaly_flags feature table
-- for efficiency, then joins back to silver for full application context.
-- Inline Haversine CTE is included as a verification / override path.
--
-- Haversine formula: distance = 2R * ASIN(SQRT(
--   SIN²(Δlat/2) + COS(lat1) * COS(lat2) * SIN²(Δlng/2) ))
-- R = 6371 km
-- =============================================================================

DECLARE OR REPLACE VARIABLE v_geo_lookback_days    INT     DEFAULT 30;
DECLARE OR REPLACE VARIABLE v_distance_threshold   DOUBLE  DEFAULT 500.0;  -- km
DECLARE OR REPLACE VARIABLE v_time_window_hours    DOUBLE  DEFAULT 2.0;

WITH geo_anomalies AS (
    SELECT
        g.application_id,
        g.ssn_hash,
        g.submission_timestamp,
        g.geo_lat,
        g.geo_lng,
        g.prev_lat,
        g.prev_lng,
        g.distance_km,
        g.hours_since_prev,
        g.geo_anomaly,
        -- Inline Haversine recompute for transparency / spot-check
        ROUND(
            2 * 6371.0 * ASIN(SQRT(
                POWER(SIN(RADIANS((g.geo_lat  - g.prev_lat)  / 2.0)), 2) +
                COS(RADIANS(g.prev_lat)) * COS(RADIANS(g.geo_lat)) *
                POWER(SIN(RADIANS((g.geo_lng  - g.prev_lng)  / 2.0)), 2)
            )),
            2
        ) AS haversine_recomputed_km
    FROM gold.geo_anomaly_flags g
    WHERE g.geo_anomaly = TRUE
      AND DATE(g.submission_timestamp) >= CURRENT_DATE() - MAKE_INTERVAL(0, 0, v_geo_lookback_days)
      AND g.distance_km    > v_distance_threshold
      AND g.hours_since_prev <= v_time_window_hours
)
SELECT
    ga.application_id,
    ga.ssn_hash,
    ga.submission_timestamp,
    ga.geo_lat                              AS current_lat,
    ga.geo_lng                              AS current_lng,
    ga.prev_lat,
    ga.prev_lng,
    ga.distance_km,
    ga.haversine_recomputed_km,
    ga.hours_since_prev,
    -- Full application context from silver
    ma.applicant_name,
    ma.income,
    ma.loan_amount,
    ma.loan_to_income_ratio,
    ma.property_address,
    -- Score context
    fsh.risk_band,
    fsh.final_score,
    fsh.ml_score,
    fsh.rules_score
FROM geo_anomalies ga
INNER JOIN silver.mortgage_applications_clean ma
    ON ma.application_id = ga.application_id
LEFT JOIN gold.fraud_score_history fsh
    ON fsh.application_id = ga.application_id
ORDER BY ga.distance_km DESC, ga.hours_since_prev ASC;


-- =============================================================================
-- Q4: HIGH-RISK INCOME PROFILES — WEEKLY AGGREGATION
-- Applications where loan_to_income_ratio > 10, grouped by ISO submission week.
-- Useful for trend analysis: rising high-LTI weeks may indicate coordinated fraud
-- campaigns using inflated income declarations.
-- =============================================================================

DECLARE OR REPLACE VARIABLE v_lti_threshold          DOUBLE  DEFAULT 10.0;
DECLARE OR REPLACE VARIABLE v_lti_lookback_weeks      INT     DEFAULT 12;

WITH high_lti AS (
    SELECT
        application_id,
        ssn_hash,
        income,
        loan_amount,
        loan_to_income_ratio,
        submission_timestamp,
        submission_date,
        -- ISO week start (Monday) for grouping
        DATE_TRUNC('week', submission_date)     AS submission_week_start,
        -- Relative week label for display
        CONCAT('W',
               LPAD(CAST(WEEKOFYEAR(submission_date) AS STRING), 2, '0'),
               '-',
               YEAR(submission_date))           AS week_label
    FROM silver.mortgage_applications_clean
    WHERE loan_to_income_ratio > v_lti_threshold
      AND submission_date >= CURRENT_DATE() - MAKE_INTERVAL(0, 0, v_lti_lookback_weeks * 7)
)
SELECT
    hl.submission_week_start,
    hl.week_label,
    COUNT(*)                                    AS high_lti_application_count,
    COUNT(DISTINCT hl.ssn_hash)                 AS distinct_applicants,
    ROUND(AVG(hl.loan_to_income_ratio), 4)      AS avg_lti_ratio,
    ROUND(MAX(hl.loan_to_income_ratio), 4)      AS max_lti_ratio,
    ROUND(PERCENTILE_APPROX(hl.loan_to_income_ratio, 0.95), 4)
                                                AS p95_lti_ratio,
    ROUND(AVG(hl.income),       2)              AS avg_income,
    ROUND(AVG(hl.loan_amount),  2)              AS avg_loan_amount,
    -- Week-over-week change (LAG)
    COUNT(*) - LAG(COUNT(*)) OVER (ORDER BY hl.submission_week_start)
                                                AS wow_count_delta,
    -- Flag weeks with > 20% increase vs prior week
    CASE
        WHEN LAG(COUNT(*)) OVER (ORDER BY hl.submission_week_start) > 0
         AND (COUNT(*) - LAG(COUNT(*)) OVER (ORDER BY hl.submission_week_start))
             / LAG(COUNT(*)) OVER (ORDER BY hl.submission_week_start) > 0.20
        THEN TRUE ELSE FALSE
    END                                         AS surge_week_flag,
    -- Risk score stats for the week's applications
    ROUND(AVG(fsh.final_score),  4)             AS avg_final_fraud_score,
    SUM(CASE WHEN fsh.risk_band = 'HIGH'   THEN 1 ELSE 0 END)
                                                AS high_risk_count,
    SUM(CASE WHEN fsh.risk_band = 'MEDIUM' THEN 1 ELSE 0 END)
                                                AS medium_risk_count
FROM high_lti hl
LEFT JOIN gold.fraud_score_history fsh
    ON fsh.application_id = hl.application_id
GROUP BY hl.submission_week_start, hl.week_label
ORDER BY hl.submission_week_start DESC;


-- =============================================================================
-- Q5: FRAUD PATTERN HEATMAP — HOUR OF DAY × DAY OF WEEK
-- Aggregates application volume and average ML fraud score across all
-- combinations of hour_of_day (0–23) and day_of_week (1=Sun … 7=Sat).
-- Used to power monitoring dashboards identifying when fraud activity peaks.
-- NULL ml_score rows are excluded from avg calculation via COALESCE filters.
-- =============================================================================

DECLARE OR REPLACE VARIABLE v_heatmap_lookback_days  INT  DEFAULT 90;

WITH application_time_features AS (
    SELECT
        ma.application_id,
        ma.ssn_hash,
        ma.submission_timestamp,
        HOUR(ma.submission_timestamp)                   AS hour_of_day,
        DAYOFWEEK(ma.submission_timestamp)              AS day_of_week_num,       -- 1=Sun, 7=Sat
        DATE_FORMAT(ma.submission_timestamp, 'EEE')     AS day_of_week_label,     -- Mon, Tue…
        CASE DAYOFWEEK(ma.submission_timestamp)
            WHEN 1 THEN 'Sunday'    WHEN 2 THEN 'Monday'   WHEN 3 THEN 'Tuesday'
            WHEN 4 THEN 'Wednesday' WHEN 5 THEN 'Thursday' WHEN 6 THEN 'Friday'
            ELSE        'Saturday'
        END                                             AS day_of_week_full,
        DAYOFWEEK(ma.submission_timestamp) IN (1, 7)    AS is_weekend,
        fsh.ml_score,
        fsh.final_score,
        fsh.risk_band
    FROM silver.mortgage_applications_clean ma
    LEFT JOIN gold.fraud_score_history fsh
        ON fsh.application_id = ma.application_id
    WHERE ma.submission_date >= CURRENT_DATE() - MAKE_INTERVAL(0, 0, v_heatmap_lookback_days)
)
SELECT
    hour_of_day,
    day_of_week_num,
    day_of_week_label,
    day_of_week_full,
    is_weekend,
    COUNT(*)                                            AS total_applications,
    -- ML score stats — only over scored applications
    ROUND(AVG(ml_score),    4)                          AS avg_ml_score,
    ROUND(MAX(ml_score),    4)                          AS max_ml_score,
    ROUND(AVG(final_score), 4)                          AS avg_final_score,
    -- Risk distribution within this cell
    SUM(CASE WHEN risk_band = 'HIGH'   THEN 1 ELSE 0 END)   AS high_risk_count,
    SUM(CASE WHEN risk_band = 'MEDIUM' THEN 1 ELSE 0 END)   AS medium_risk_count,
    SUM(CASE WHEN risk_band = 'LOW'    THEN 1 ELSE 0 END)   AS low_risk_count,
    SUM(CASE WHEN risk_band IS NULL    THEN 1 ELSE 0 END)   AS unscored_count,
    -- High-risk rate (only over scored applications)
    ROUND(
        SUM(CASE WHEN risk_band = 'HIGH' THEN 1 ELSE 0 END)
        / NULLIF(SUM(CASE WHEN risk_band IS NOT NULL THEN 1 ELSE 0 END), 0),
        4
    )                                                   AS high_risk_rate,
    -- Relative volume index vs overall average (> 1.0 = above average activity for this cell)
    ROUND(
        COUNT(*) / AVG(COUNT(*)) OVER (),
        3
    )                                                   AS relative_volume_index
FROM application_time_features
GROUP BY
    hour_of_day, day_of_week_num, day_of_week_label, day_of_week_full, is_weekend
ORDER BY
    day_of_week_num, hour_of_day;


-- =============================================================================
-- Q6: TIME TRAVEL AUDIT QUERIES
-- 6A: Point-in-time snapshot — state of a specific application AS OF a timestamp
-- 6B: Full change history — all CDF entries for a specific application_id
--
-- Delta time travel is supported on all tables in this solution.
-- CDF is enabled on: bronze.mortgage_applications, silver.mortgage_applications_clean,
--   gold.fraud_velocity_metrics, gold.geo_anomaly_flags, gold.fraud_score_history.
-- =============================================================================

-- ── Parameters ───────────────────────────────────────────────────────────────
DECLARE OR REPLACE VARIABLE v_target_application_id   STRING    DEFAULT 'APP-00000000-0000-0000-0000-000000000001';
DECLARE OR REPLACE VARIABLE v_as_of_timestamp         TIMESTAMP DEFAULT CURRENT_TIMESTAMP() - INTERVAL 1 HOUR;
DECLARE OR REPLACE VARIABLE v_cdf_start_timestamp     TIMESTAMP DEFAULT CURRENT_TIMESTAMP() - INTERVAL 7 DAYS;

-- ────────────────────────────────────────────────────────────────────────────
-- Q6A: Point-in-time silver snapshot — what did this record look like at
--      v_as_of_timestamp? Useful for investigating what state the fraud engine
--      saw when it evaluated the application.
-- ────────────────────────────────────────────────────────────────────────────
SELECT
    ma.application_id,
    ma.ssn_hash,
    ma.applicant_name,
    ma.income,
    ma.loan_amount,
    ma.loan_to_income_ratio,
    ma.property_address,
    ma.submission_timestamp,
    ma.geo_lat,
    ma.geo_lng,
    ma._last_updated,
    -- Attach the scoring state at the same point in time
    fsh.rules_score,
    fsh.ml_score,
    fsh.final_score,
    fsh.risk_band,
    fsh.triggered_rules,
    fsh.model_version,
    fsh.decision_timestamp
FROM silver.mortgage_applications_clean TIMESTAMP AS OF v_as_of_timestamp AS ma
LEFT JOIN gold.fraud_score_history TIMESTAMP AS OF v_as_of_timestamp AS fsh
    ON fsh.application_id = ma.application_id
WHERE ma.application_id = v_target_application_id;


-- ────────────────────────────────────────────────────────────────────────────
-- Q6B: Full CDF change history — every insert, update, and delete event
--      recorded for this application_id across all CDF-enabled tables.
-- ────────────────────────────────────────────────────────────────────────────

-- Silver clean changes
SELECT
    'silver.mortgage_applications_clean'    AS source_table,
    _change_type,
    _commit_timestamp                       AS event_timestamp,
    _commit_version                         AS delta_version,
    application_id,
    ssn_hash,
    income,
    loan_amount,
    loan_to_income_ratio,
    submission_timestamp,
    property_address,
    _last_updated
FROM table_changes('silver.mortgage_applications_clean', v_cdf_start_timestamp)
WHERE application_id = v_target_application_id

UNION ALL

-- Fraud score history changes
SELECT
    'gold.fraud_score_history'              AS source_table,
    _change_type,
    _commit_timestamp                       AS event_timestamp,
    _commit_version                         AS delta_version,
    application_id,
    ssn_hash,
    ml_score                                AS income,       -- aliased for UNION shape
    final_score                             AS loan_amount,
    NULL                                    AS loan_to_income_ratio,
    decision_timestamp                      AS submission_timestamp,
    risk_band                               AS property_address,
    decision_timestamp                      AS _last_updated
FROM table_changes('gold.fraud_score_history', v_cdf_start_timestamp)
WHERE application_id = v_target_application_id

ORDER BY event_timestamp, source_table, _change_type;


-- ────────────────────────────────────────────────────────────────────────────
-- Q6C: Delta table version history for the silver table (operational)
-- Shows when each write occurred, who triggered it, and how many files changed.
-- Useful for incident response: identify which job version introduced bad data.
-- ────────────────────────────────────────────────────────────────────────────
DESCRIBE HISTORY silver.mortgage_applications_clean
LIMIT 20;


-- =============================================================================
-- Q7: TOP FRAUD INDICATORS — TRIGGERED RULE FREQUENCY ANALYSIS
-- Identifies which triggered rule names co-occur most often with HIGH risk
-- decisions in the last 7 days.
-- triggered_rules is an ARRAY<STRING> — EXPLODE via LATERAL VIEW or inline.
-- Includes co-occurrence pairs to surface rules that tend to fire together.
-- =============================================================================

DECLARE OR REPLACE VARIABLE v_top_rules_lookback_days  INT  DEFAULT 7;
DECLARE OR REPLACE VARIABLE v_top_n_rules               INT  DEFAULT 10;

-- ── Single-rule frequency ────────────────────────────────────────────────────
WITH high_risk_decisions AS (
    SELECT
        application_id,
        ssn_hash,
        risk_band,
        final_score,
        ml_score,
        rules_score,
        decision_timestamp,
        model_version,
        triggered_rules
    FROM gold.fraud_score_history
    WHERE risk_band = 'HIGH'
      AND decision_date >= CURRENT_DATE() - MAKE_INTERVAL(0, 0, v_top_rules_lookback_days)
      AND triggered_rules IS NOT NULL
      AND SIZE(triggered_rules) > 0
),
exploded_rules AS (
    SELECT
        hrd.application_id,
        hrd.final_score,
        hrd.ml_score,
        hrd.rules_score,
        hrd.decision_timestamp,
        rule_name
    FROM high_risk_decisions hrd
    LATERAL VIEW EXPLODE(hrd.triggered_rules) AS rule_name
),
rule_stats AS (
    SELECT
        rule_name,
        COUNT(DISTINCT application_id)              AS high_risk_applications,
        ROUND(AVG(final_score), 4)                  AS avg_final_score,
        ROUND(AVG(ml_score),    4)                  AS avg_ml_score,
        ROUND(AVG(rules_score), 4)                  AS avg_rules_score,
        ROUND(MIN(final_score), 4)                  AS min_final_score,
        ROUND(MAX(final_score), 4)                  AS max_final_score,
        -- Share of all HIGH decisions that have this rule
        ROUND(
            COUNT(DISTINCT application_id)
            / COUNT(DISTINCT application_id) OVER (),
            4
        )                                           AS pct_of_high_decisions
    FROM exploded_rules
    GROUP BY rule_name
)
SELECT
    RANK() OVER (ORDER BY high_risk_applications DESC)  AS rank,
    rule_name,
    high_risk_applications,
    ROUND(pct_of_high_decisions * 100, 2)               AS pct_of_high_decisions,
    avg_final_score,
    avg_ml_score,
    avg_rules_score,
    min_final_score,
    max_final_score
FROM rule_stats
ORDER BY high_risk_applications DESC
LIMIT v_top_n_rules;


-- ── Rule co-occurrence matrix — which pairs fire together most often ─────────
WITH high_risk_decisions AS (
    SELECT application_id, triggered_rules
    FROM gold.fraud_score_history
    WHERE risk_band = 'HIGH'
      AND decision_date >= CURRENT_DATE() - MAKE_INTERVAL(0, 0, v_top_rules_lookback_days)
      AND triggered_rules IS NOT NULL
      AND SIZE(triggered_rules) >= 2    -- only multi-rule decisions
),
rule_pairs AS (
    SELECT
        hrd.application_id,
        r1.rule_name   AS rule_a,
        r2.rule_name   AS rule_b
    FROM high_risk_decisions hrd
    LATERAL VIEW EXPLODE(hrd.triggered_rules) AS rule_name
    -- Self-join exploded table; use < to avoid duplicate pairs and self-pairs
    LATERAL VIEW EXPLODE(hrd.triggered_rules) AS rule_b
    JOIN (SELECT application_id, rule_name FROM high_risk_decisions
          LATERAL VIEW EXPLODE(triggered_rules) AS rule_name) r1
        ON r1.application_id = hrd.application_id
    JOIN (SELECT application_id, rule_name FROM high_risk_decisions
          LATERAL VIEW EXPLODE(triggered_rules) AS rule_name) r2
        ON r2.application_id = hrd.application_id
    WHERE r1.rule_name < r2.rule_name
)
SELECT
    rule_a,
    rule_b,
    COUNT(DISTINCT application_id)  AS co_occurrence_count,
    ROUND(
        COUNT(DISTINCT application_id)
        / (SELECT COUNT(*) FROM gold.fraud_score_history
           WHERE risk_band = 'HIGH'
             AND decision_date >= CURRENT_DATE() - MAKE_INTERVAL(0, 0, v_top_rules_lookback_days)),
        4
    )                               AS pct_of_all_high_decisions
FROM rule_pairs
GROUP BY rule_a, rule_b
HAVING COUNT(DISTINCT application_id) > 1
ORDER BY co_occurrence_count DESC
LIMIT 20;
