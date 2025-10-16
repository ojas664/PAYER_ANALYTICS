-- models/gold/marts/mart_member_health_profile.sql
{{ config(
  schema='GOLD_MART',
  alias='MART_MEMBER_HEALTH_PROFILE',
  materialized='table'
) }}

WITH chronic_conditions_list AS (
    SELECT * FROM (VALUES
        ('44054006', 'Diabetes'),
        ('195967001', 'Asthma'),
        ('59621000', 'Hypertension'),
        ('162864005', 'Obesity (BMI 30+)'),
        ('15777000', 'Prediabetes')
    ) AS t (condition_code, condition_name)
),
patient_conditions AS (
    SELECT
        c.person_sk,
        cc.condition_name
    FROM {{ ref('silver_condition') }} c
    JOIN chronic_conditions_list cc
        ON c.code = cc.condition_code
    GROUP BY 1, 2
),
patient_risk_profile AS (
    SELECT
        person_sk,
        COUNT(DISTINCT condition_name) AS number_of_chronic_conditions
    FROM patient_conditions
    GROUP BY 1
),
-- **NEW: Add this CTE to find the most recent payer for each member**
member_latest_payer AS (
    SELECT
        person_sk,
        payer_sk_norm AS payer_sk
    FROM {{ ref('payer_enrollment_xwalk') }}
    -- Get the most recent enrollment record for each person
    QUALIFY ROW_NUMBER() OVER (PARTITION BY person_sk ORDER BY end_date_norm DESC) = 1
)

SELECT
    pat.patient_sk,
    -- **NEW: Add the payer_sk for relationships**
    mlp.payer_sk,
    pat.age_band,
    pat.gender,
    COALESCE(pr.number_of_chronic_conditions, 0) AS number_of_chronic_conditions,
    CASE
        WHEN COALESCE(pr.number_of_chronic_conditions, 0) = 0 THEN '0 Conditions'
        WHEN pr.number_of_chronic_conditions = 1 THEN '1 Condition'
        WHEN pr.number_of_chronic_conditions = 2 THEN '2 Conditions'
        WHEN pr.number_of_chronic_conditions >= 3 THEN '3+ Conditions (Poly-chronic)'
    END AS risk_band
FROM {{ ref('dim_patient') }} pat
LEFT JOIN patient_risk_profile pr
    ON pat.patient_sk = pr.person_sk
-- **NEW: Join in the payer information**
LEFT JOIN member_latest_payer mlp
    ON pat.patient_sk = mlp.person_sk