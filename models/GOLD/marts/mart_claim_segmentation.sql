-- models/gold/marts/mart_claim_segmentation.sql
{{ config(
  schema='GOLD_MART',
  alias='MART_CLAIM_SEGMENTATION',
  materialized='view'
) }}

SELECT
    claim_item_sk,
    payer_sk,
    billed_amount,
    -- Categorize each claim into a value bucket
    CASE
        WHEN billed_amount < 100 THEN 'A. < $100'
        WHEN billed_amount BETWEEN 100 AND 500 THEN 'B. $100 - $500'
        WHEN billed_amount BETWEEN 501 AND 2000 THEN 'C. $501 - $2,000'
        WHEN billed_amount > 2000 THEN 'D. > $2,000'
        ELSE 'Unknown'
    END AS claim_value_band
FROM
    {{ ref('fact_claim_transactions') }}