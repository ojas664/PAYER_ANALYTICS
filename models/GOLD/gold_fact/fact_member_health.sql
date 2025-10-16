{{ config(
 schema='GOLD_FACT',
 alias='FACT_MEMBER_HEALTH',
 materialized='table'
) }}

WITH monthly_member_enrollment AS (
    -- Pivot Enrollment Dates to a Monthly Grain
    SELECT
        person_sk,
        payer_sk_norm AS payer_sk,
        DATE_TRUNC('month', start_date_norm) AS enrollment_start_month,
        DATE_TRUNC('month', COALESCE(end_date_norm, CURRENT_DATE())) AS enrollment_end_month
    FROM {{ ref('payer_enrollment_xwalk') }} pe
),

-- Generates one row for every month a person was enrolled
member_month AS (
    SELECT
        me.person_sk,
        me.payer_sk,
        d.date_day AS calendar_month
    FROM monthly_member_enrollment me
    JOIN {{ ref('dim_date') }} d
        ON d.date_day >= me.enrollment_start_month
        AND d.date_day <= me.enrollment_end_month
        AND d.day = 1
),

er_visits AS (
  SELECT
    person_sk,
    DATE_TRUNC('month', start_ts) AS calendar_month,
    COUNT(encounter_sk) AS er_visit_count
  FROM {{ ref('encounter_xwalk') }}
  WHERE LOWER(encounter_class_display) IN ('emergency', 'emer')
  GROUP BY 1, 2
),

member_conditions AS (
  SELECT
    c.person_sk,
    LISTAGG(DISTINCT map.clean_name, ', ') WITHIN GROUP (ORDER BY map.clean_name) AS conditions,
    COUNT(DISTINCT CASE WHEN map.category = 'Clinical' THEN map.clean_name END) AS number_of_chronic_conditions
  FROM {{ ref('silver_condition') }} c
  JOIN {{ ref('condition_name_mapping') }} map
    -- FIX APPLIED: Explicitly cast the join keys to VARCHAR
    ON c.code::VARCHAR = map.condition_code::VARCHAR
  GROUP BY 1
)

SELECT
  mm.person_sk AS patient_sk,
  mm.payer_sk,
  mm.calendar_month,
  COALESCE(ev.er_visit_count, 0) AS er_visits,
  mc.conditions,
  COALESCE(mc.number_of_chronic_conditions, 0) AS number_of_chronic_conditions,
  CASE
    WHEN COALESCE(mc.number_of_chronic_conditions, 0) = 0 THEN '0 Conditions'
    WHEN mc.number_of_chronic_conditions = 1 THEN '1 Condition'
    WHEN mc.number_of_chronic_conditions = 2 THEN '2 Conditions'
    WHEN mc.number_of_chronic_conditions >= 3 THEN '3+ Conditions (Poly-chronic)'
  END AS risk_band
FROM member_month mm
LEFT JOIN er_visits ev
  ON mm.person_sk = ev.person_sk AND mm.calendar_month = ev.calendar_month
LEFT JOIN member_conditions mc
  ON mm.person_sk = mc.person_sk