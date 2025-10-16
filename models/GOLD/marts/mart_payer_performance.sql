-- models/gold/marts/mart_payer_performance.sql
{{ config(
  schema='GOLD_MART',
  alias='MART_PAYER_PERFORMANCE',
  materialized='view'
) }}

SELECT
    -- Dimension Key for Power BI relationships
    f.payer_sk,
    p.payer_name,

    -- Core Comparative Measures
    COUNT(DISTINCT f.claim_item_sk) AS total_claims,
    SUM(f.billed_amount) AS total_billed_amount,
    AVG(f.billed_amount) AS avg_billed_per_claim

FROM
    {{ ref('fact_claim_transactions') }} f
JOIN {{ ref('dim_payer') }} p
    ON f.payer_sk = p.payer_sk
GROUP BY
    f.payer_sk,
    p.payer_name
HAVING
    total_claims > 50 -- Filter out very small payers to reduce noise