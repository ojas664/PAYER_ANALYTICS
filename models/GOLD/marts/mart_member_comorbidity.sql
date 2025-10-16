-- models/gold/marts/mart_member_comorbidity.sql
{{ config(
  schema='GOLD_MART',
  alias='MART_MEMBER_COMORBIDITY',
  materialized='table'
) }}

-- This model finds pairs of chronic conditions that patients have simultaneously.
-- It self-joins the member conditions table to create these pairs.

SELECT
    condition1.condition_name AS primary_condition,
    condition2.condition_name AS secondary_condition,
    COUNT(DISTINCT condition1.patient_sk) AS shared_member_count
FROM
    {{ ref('mart_member_conditions') }} AS condition1
JOIN
    {{ ref('mart_member_conditions') }} AS condition2
    ON condition1.patient_sk = condition2.patient_sk
WHERE
    -- This condition prevents duplicate pairs (e.g., Diabetes-Hypertension is the same as Hypertension-Diabetes)
    -- and prevents a condition from being paired with itself.
    condition1.condition_name < condition2.condition_name
GROUP BY
    1, 2
ORDER BY
    shared_member_count DESC