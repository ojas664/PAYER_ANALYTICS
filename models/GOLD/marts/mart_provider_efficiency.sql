-- models/gold/marts/mart_provider_efficiency.sql
{{ config(
  schema='GOLD_MART',
  alias='MART_PROVIDER_EFFICIENCY',
  materialized='view'
) }}

SELECT
    -- Dimension Key for Power BI relationships
    f.provider_sk,

    -- Attribute for charting
    p.provider_name,

    -- Measures for Scatter Plot Axes
    COUNT(DISTINCT f.claim_item_sk) AS number_of_claims,
    SUM(f.billed_amount) AS total_billed_amount,
    AVG(f.billed_amount) AS avg_billed_per_claim
FROM
    {{ ref('fact_claim_transactions') }} f
JOIN {{ ref('dim_provider') }} p
    ON f.provider_sk = p.provider_sk
WHERE
    p.provider_name != 'Unknown' -- Exclude unknown providers from this analysis
GROUP BY
    f.provider_sk,
    p.provider_name
HAVING
    number_of_claims > 20 -- Set a minimum threshold to make the scatter plot readable