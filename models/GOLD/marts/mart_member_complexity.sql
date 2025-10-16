-- models/gold/marts/mart_member_complexity.sql
{{ config(
  schema='GOLD_MART',
  alias='MART_MEMBER_COMPLEXITY',
  materialized='table'
) }}

WITH enrollment_overlap_check AS (
    -- **STEP 1: Calculate the lag for every single enrollment row first.**
    SELECT
        person_sk,
        -- This flag is 1 if an overlap exists for this specific row, otherwise 0.
        CASE
            WHEN start_date_norm < LAG(end_date_norm, 1) OVER (PARTITION BY person_sk ORDER BY start_date_norm)
            THEN 1
            ELSE 0
        END AS is_overlap
    FROM
        {{ ref('payer_enrollment_xwalk') }}
),

member_insurance_overlap AS (
    -- **STEP 2: Now, aggregate the results from the CTE above.**
    SELECT
        person_sk,
        -- The MAX function finds if any overlap (value=1) exists for the member.
        MAX(is_overlap) AS has_dual_insurance_flag
    FROM
        enrollment_overlap_check
    GROUP BY 1
),

member_claim_counts AS (
    -- This CTE remains unchanged.
    SELECT
        person_sk,
        COUNT(DISTINCT claim_sk) AS total_claim_count
    FROM
        {{ ref('silver_claim') }}
    GROUP BY 1
),

member_latest_payer AS (
    -- This CTE also remains unchanged.
    SELECT
        person_sk,
        payer_sk_norm AS payer_sk
    FROM {{ ref('payer_enrollment_xwalk') }}
    QUALIFY ROW_NUMBER() OVER (PARTITION BY person_sk ORDER BY end_date_norm DESC) = 1
)

SELECT
    p.patient_sk,
    COALESCE(mlp.payer_sk, '-1') AS payer_sk,
    p.first_name,
    p.last_name,
    p.age_band,
    COALESCE(mio.has_dual_insurance_flag, 0)::BOOLEAN AS has_dual_insurance,
    COALESCE(mcc.total_claim_count, 0) AS total_claims
FROM
    {{ ref('dim_patient') }} p
LEFT JOIN member_insurance_overlap mio
    ON p.patient_sk = mio.person_sk
LEFT JOIN member_claim_counts mcc
    ON p.patient_sk = mcc.person_sk
LEFT JOIN member_latest_payer mlp
    ON p.patient_sk = mlp.person_sk