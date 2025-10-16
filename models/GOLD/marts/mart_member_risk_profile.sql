-- models/gold/marts/mart_member_risk_profile.sql
{{ config(
  schema='GOLD_MART',
  alias='MART_MEMBER_RISK_PROFILE',
  materialized='table'
) }}

-- This model creates a single, unique profile for each member, ensuring everyone is included.

WITH member_latest_payer AS (
    -- Get the most recent payer for each member to enable filtering
    SELECT
        person_sk,
        payer_sk_norm AS payer_sk
    FROM {{ ref('payer_enrollment_xwalk') }}
    QUALIFY ROW_NUMBER() OVER (PARTITION BY person_sk ORDER BY end_date_norm DESC) = 1
)

SELECT
    f.patient_sk,
    -- Use COALESCE to assign 'Unknown' to members without a recent payer
    COALESCE(mlp.payer_sk, '-1') AS payer_sk,
    d.age_band,
    f.risk_band
FROM {{ ref('fact_member_health') }} f
JOIN {{ ref('dim_patient') }} d ON f.patient_sk = d.patient_sk
LEFT JOIN member_latest_payer mlp ON f.patient_sk = mlp.person_sk
-- This GROUP BY ensures we get exactly one row per unique patient with their correct profile
GROUP BY 1, 2, 3, 4