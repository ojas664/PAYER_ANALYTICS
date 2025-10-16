-- models/gold/facts/fact_claim_details.sql
{{ config(
 schema='GOLD_FACT',
 alias='FACT_CLAIM_DETAILS',
 materialized='table'
) }}

WITH claim_periods AS (
  -- Ensure the partitioning/ordering fields are reliable
  SELECT
    claim_sk,
    person_sk,
    billable_start_ts,
    billable_end_ts,
    -- Use the start/end TS fields for lag to maintain time precision
    LAG(billable_end_ts, 1) OVER (
     PARTITION BY person_sk 
     ORDER BY billable_start_ts, billable_end_ts
    ) AS previous_claim_end_ts
  FROM
    {{ ref('silver_claim') }}
  WHERE
    -- Filter out claims that cannot establish a period
    billable_start_ts IS NOT NULL AND billable_end_ts IS NOT NULL
)

SELECT
  claim_sk,
  person_sk,
  billable_start_ts,
  billable_end_ts,
  -- The key logic: If the current claim started before the previous one ended, it's an overlap.
  CASE
    WHEN billable_start_ts < previous_claim_end_ts THEN TRUE
    ELSE FALSE
  END AS has_overlapping_claim
FROM
  claim_periods

































