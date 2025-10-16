-- models/gold/marts/mart_member_conditions.sql
{{ config(
  schema='GOLD_MART',
  alias='MART_MEMBER_CONDITIONS',
  materialized='view'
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
-- **NEW: Add this CTE to find the most recent payer for each member**
member_latest_payer AS (
    SELECT
        person_sk,
        payer_sk_norm AS payer_sk
    FROM {{ ref('payer_enrollment_xwalk') }}
    QUALIFY ROW_NUMBER() OVER (PARTITION BY person_sk ORDER BY end_date_norm DESC) = 1
)

SELECT
    c.person_sk AS patient_sk,
    -- **NEW: Add the payer_sk for relationships**
    mlp.payer_sk,
    cc.condition_name
FROM {{ ref('silver_condition') }} c
JOIN chronic_conditions_list cc
    ON c.code = cc.condition_code
-- **NEW: Join in the payer information**
LEFT JOIN member_latest_payer mlp
    ON c.person_sk = mlp.person_sk
GROUP BY 1, 2, 3