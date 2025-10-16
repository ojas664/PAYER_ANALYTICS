-- models/gold/marts/mart_procedure_expenditure.sql
{{ config(
  schema='GOLD_MART',
  alias='MART_PROCEDURE_EXPENDITURE',
  materialized='table'
) }}

SELECT
    c.payer_sk_norm AS payer_sk,
    s.service_code_description AS procedure_name,
    SUM(ci.net_value) AS total_billed_amount,
    COUNT(ci.record_sk) AS number_of_procedures_billed
FROM
    {{ ref('silver_claim_item') }} ci
JOIN {{ ref('silver_claim') }} c
    ON ci.claim_sk = c.claim_sk
-- Join to the service code dimension to get the proper name and filter for procedures
JOIN {{ ref('dim_service_codes') }} s
    ON ci.product_code = s.service_code
    AND s.code_type = 'PROCEDURE'
WHERE
    ci.net_value IS NOT NULL AND ci.net_value > 0
GROUP BY
    1, 2