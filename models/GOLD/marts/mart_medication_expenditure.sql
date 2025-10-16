-- models/gold/marts/mart_medication_expenditure.sql
{{ config(
  schema='GOLD_MART',
  alias='MART_MEDICATION_EXPENDITURE',
  materialized='table'
) }}

WITH medication_claims AS (
    SELECT
        mr.medication_display,
        c.payer_sk_norm AS payer_sk,
        ci.net_value AS billed_amount
    FROM {{ ref('silver_medication_request') }} mr
    JOIN {{ ref('silver_claim_item') }} ci
        ON mr.encounter_sk = ci.encounter_sk
    JOIN {{ ref('silver_claim') }} c
        ON ci.claim_sk = c.claim_sk
    WHERE
        ci.net_value IS NOT NULL AND ci.net_value > 0
)

SELECT
    payer_sk,
    medication_display AS medication_name,
    SUM(billed_amount) AS total_billed_amount,
    COUNT(*) AS number_of_prescriptions
FROM
    medication_claims
GROUP BY
    1, 2
