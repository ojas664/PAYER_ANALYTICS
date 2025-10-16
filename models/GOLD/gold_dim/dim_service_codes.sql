-- models/gold/dims/dim_service_codes.sql
{{ config(
  schema='GOLD_DIM',
  alias='DIM_SERVICE_CODES',
  materialized='table'
) }}

WITH all_codes AS (
    SELECT
        diagnosis_code AS service_code,
        diagnosis_display AS service_code_description,
        'DIAGNOSIS' AS code_type
    FROM {{ ref('silver_claim_diagnosis') }}
    WHERE service_code IS NOT NULL

    UNION ALL

    SELECT
        product_code AS service_code,
        product_display AS service_code_description,
        'PROCEDURE' AS code_type
    FROM {{ ref('silver_claim_item') }}
    WHERE service_code IS NOT NULL
)

SELECT
    {{ dbt_utils.generate_surrogate_key(['service_code', 'code_type']) }} AS service_code_sk,
    service_code,
    service_code_description,
    code_type
FROM all_codes
-- **This QUALIFY clause is the key fix that guarantees one unique row per code.**
QUALIFY ROW_NUMBER() OVER (PARTITION BY service_code, code_type ORDER BY service_code_description DESC) = 1