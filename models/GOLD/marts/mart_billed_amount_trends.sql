-- models/gold/marts/mart_billed_amount_trends.sql
{{ config(
  schema='GOLD_MART',
  alias='MART_BILLED_AMOUNT_TRENDS',
  materialized='view'
) }}

SELECT
    -- Dimension Keys for Power BI relationships
    f.payer_sk,
    f.provider_sk,
    f.patient_sk,
    f.dim_date_sk,

    -- Attributes for charting
    d.year_month,
    d.month_name,
    d.year,
    p.payer_name,
    prov.provider_name,
    pat.age_band,

    -- Measures
    SUM(f.billed_amount) AS total_billed_amount,
    COUNT(DISTINCT f.claim_item_sk) AS number_of_claims
FROM
    {{ ref('fact_claim_transactions') }} f
JOIN {{ ref('dim_date') }} d ON f.dim_date_sk = d.dim_date_sk
JOIN {{ ref('dim_payer') }} p ON f.payer_sk = p.payer_sk
JOIN {{ ref('dim_provider') }} prov ON f.provider_sk = prov.provider_sk
JOIN {{ ref('dim_patient') }} pat ON f.patient_sk = pat.patient_sk
GROUP BY
    f.payer_sk,
    f.provider_sk,
    f.patient_sk,
    f.dim_date_sk,
    d.year_month,
    d.month_name,
    d.year,
    p.payer_name,
    prov.provider_name,
    pat.age_band