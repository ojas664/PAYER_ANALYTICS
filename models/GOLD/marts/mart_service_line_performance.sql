-- models/gold/marts/mart_service_line_performance.sql
{{ config(
  schema='GOLD_MART',
  alias='MART_SERVICE_LINE_PERFORMANCE',
  materialized='view'
) }}

SELECT
    -- Dimension Keys for Power BI relationships
    f.primary_diagnosis_sk,
    f.payer_sk,

    -- Attributes for charting
    s.service_code_description AS diagnosis_description,
    p.payer_name,

    -- Measures
    SUM(f.billed_amount) AS total_billed_amount,
    COUNT(DISTINCT f.claim_item_sk) AS number_of_claims,
    AVG(f.billed_amount) AS avg_billed_amount
FROM
    {{ ref('fact_claim_transactions') }} f
JOIN {{ ref('dim_service_codes') }} s
    ON f.primary_diagnosis_sk = s.service_code_sk
JOIN {{ ref('dim_payer') }} p
    ON f.payer_sk = p.payer_sk
WHERE
    s.code_type = 'DIAGNOSIS'
GROUP BY
    f.primary_diagnosis_sk,
    f.payer_sk,
    s.service_code_description,
    p.payer_name