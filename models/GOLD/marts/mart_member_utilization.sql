-- models/gold/marts/mart_member_utilization.sql
{{ config(
  schema='GOLD_MART',
  alias='MART_MEMBER_UTILIZATION',
  materialized='table'
) }}

-- This model aggregates utilization metrics by payer and month.

SELECT
    calendar_month,
    payer_sk,
    COUNT(DISTINCT patient_sk) as unique_members,
    SUM(er_visits) AS total_er_visits,
    -- Safely calculate the rate per 1,000 members
    (SUM(er_visits) / NULLIF(COUNT(DISTINCT patient_sk), 0)) * 1000 AS er_visits_per_1000
FROM {{ ref('fact_member_health') }}
GROUP BY 1, 2