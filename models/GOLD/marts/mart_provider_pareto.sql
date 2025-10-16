-- models/gold/marts/mart_provider_pareto.sql
{{ config(
  schema='GOLD_MART',
  alias='MART_PROVIDER_PARETO',
  materialized='table'
) }}

WITH provider_billing AS (
    SELECT
        p.provider_name,
        SUM(f.billed_amount) AS total_billed_amount
    FROM {{ ref('fact_claim_transactions') }} f
    JOIN {{ ref('dim_provider') }} p ON f.provider_sk = p.provider_sk
    WHERE p.provider_name != 'Unknown'
    GROUP BY 1
),
pareto_calcs AS (
    SELECT
        provider_name,
        total_billed_amount,
        SUM(total_billed_amount) OVER (ORDER BY total_billed_amount DESC) AS cumulative_billed_amount,
        SUM(total_billed_amount) OVER () AS grand_total_billed_amount
    FROM provider_billing
)
SELECT
    provider_name,
    total_billed_amount,
    cumulative_billed_amount,
    -- Calculate the cumulative percentage
    cumulative_billed_amount / grand_total_billed_amount AS cumulative_percentage
FROM pareto_calcs
ORDER BY total_billed_amount DESC