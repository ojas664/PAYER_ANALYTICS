-- models/gold/marts/mart_payer_population_health.sql
{{ config(
  schema='GOLD_MART',
  alias='MART_PAYER_POPULATION_HEALTH',
  materialized='table'
) }}

WITH member_health_base AS (
    SELECT
        f.patient_sk,
        f.payer_sk,
        f.calendar_month,
        d.age_band,
        f.risk_band,
        f.number_of_chronic_conditions,
        TRIM(value) AS condition_name
    FROM {{ ref('fact_member_health') }} f
    JOIN {{ ref('dim_patient') }} d ON f.patient_sk = d.patient_sk
    , LATERAL FLATTEN(INPUT => SPLIT(f.conditions, ','))
),

er_visits_base AS (
    SELECT
        f.payer_sk,
        f.calendar_month,
        SUM(f.er_visits) AS total_er_visits
    FROM {{ ref('fact_member_health') }} f
    GROUP BY 1, 2
),

member_months AS (
    SELECT
        payer_sk,
        calendar_month,
        COUNT(DISTINCT patient_sk) AS unique_members
    FROM {{ ref('fact_member_health') }}
    GROUP BY 1, 2
)

SELECT
    -- Payer and Time Dimensions
    p.payer_sk, -- **THE FIX: This line was missing and has been added.**
    p.payer_name,
    h.calendar_month,

    -- Health Profile Dimensions
    h.age_band,
    h.risk_band,
    h.condition_name,

    -- Measures
    COUNT(DISTINCT h.patient_sk) AS member_count,
    m.unique_members AS total_monthly_members,
    e.total_er_visits,
    (e.total_er_visits / NULLIF(m.unique_members, 0)) * 1000 AS er_visits_per_1000_members

FROM member_health_base h
JOIN {{ ref('dim_payer') }} p ON h.payer_sk = p.payer_sk
LEFT JOIN member_months m ON h.payer_sk = m.payer_sk AND h.calendar_month = m.calendar_month
LEFT JOIN er_visits_base e ON h.payer_sk = e.payer_sk AND h.calendar_month = e.calendar_month
GROUP BY ALL