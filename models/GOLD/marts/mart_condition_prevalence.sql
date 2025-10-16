-- models/gold/marts/mart_condition_prevalence.sql
{{ config(
  schema='GOLD_MART',
  alias='MART_CONDITION_PREVALENCE',
  materialized='table'
) }}

-- This model creates the data for the condition prevalence bar chart,
-- grouping non-clinical findings into an 'Other' category.

WITH member_latest_payer AS (
    -- First, get the most recent payer for each member for filtering
    SELECT
        person_sk,
        payer_sk_norm AS payer_sk
    FROM {{ ref('payer_enrollment_xwalk') }}
    QUALIFY ROW_NUMBER() OVER (PARTITION BY person_sk ORDER BY end_date_norm DESC) = 1
)

SELECT
    COALESCE(mlp.payer_sk, '-1') AS payer_sk,

    -- **THE KEY LOGIC: Use the category from the seed file to group conditions**
    CASE
        WHEN map.category = 'Clinical' THEN map.clean_name
        ELSE 'Other Conditions'
    END AS condition_group,

    COUNT(DISTINCT cond.person_sk) AS member_count

FROM {{ ref('silver_condition') }} cond
JOIN {{ ref('condition_name_mapping') }} map
    ON cond.code::VARCHAR = map.condition_code::VARCHAR
LEFT JOIN member_latest_payer mlp
    ON cond.person_sk = mlp.person_sk
GROUP BY 1, 2