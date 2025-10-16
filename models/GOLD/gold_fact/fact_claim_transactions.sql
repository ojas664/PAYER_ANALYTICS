-- models/gold/facts/fact_claim_transactions.sql
{{ config(
 schema='GOLD_FACT',
 alias='FACT_CLAIM_TRANSACTIONS',
 materialized='incremental',
 incremental_strategy='merge',
 unique_key=['claim_item_sk']
) }}

WITH claim_base AS (
 SELECT
  ci.record_sk AS claim_item_sk,
  ci.claim_sk,
  c.person_sk,
  c.payer_sk_norm,
  c.provider_id AS provider_src_id,
  c.facility_id AS location_src_id,
  c.status AS claim_status,
  COALESCE(c.billable_start_ts, c.created_ts)::DATE AS service_date,
  c.created_ts AS claim_created_ts,
  ci.net_value AS billed_amount,
  c.src__ingested_ts
 FROM {{ ref('silver_claim_item') }} AS ci
 INNER JOIN {{ ref('silver_claim') }} AS c
  ON ci.claim_sk = c.claim_sk
 WHERE
  ci.net_value IS NOT NULL AND ci.net_value > 0

 {% if is_incremental() %}
  -- Use the safer incremental filter based on ingested time
  AND c.src__ingested_ts > (SELECT MAX(src__ingested_ts) FROM {{ this }})
 {% endif %}
),

claim_level_diagnoses AS (
 SELECT
  claim_sk,
  diagnosis_code
 FROM {{ ref('silver_claim_diagnosis') }}
 QUALIFY ROW_NUMBER() OVER (PARTITION BY claim_sk ORDER BY sequence) = 1
)

SELECT
 -- Primary Key
 b.claim_item_sk,

 -- Dimension Foreign Keys
 COALESCE(d.dim_date_sk, -1) AS dim_date_sk,
 b.person_sk AS patient_sk,
 COALESCE(b.payer_sk_norm, '-1') AS payer_sk,
 COALESCE(prov.provider_sk, '-1') AS provider_sk,
 COALESCE(loc.location_sk, '-1') AS location_sk,
 COALESCE(dx_dim.service_code_sk, '-1') AS primary_diagnosis_sk,

 -- Measures
 b.billed_amount,
 CASE WHEN LOWER(b.claim_status) = 'closed' THEN 1 ELSE 0 END AS is_closed_claim,
 TIMEDIFF(HOUR, b.claim_created_ts, b.src__ingested_ts) AS data_pipeline_lag_hours,

 -- Audit Column
 b.src__ingested_ts

FROM claim_base b
LEFT JOIN {{ ref('dim_date') }} d ON b.service_date = d.date_day
LEFT JOIN claim_level_diagnoses dx ON b.claim_sk = dx.claim_sk
LEFT JOIN {{ ref('dim_service_codes') }} dx_dim ON dx.diagnosis_code = dx_dim.service_code AND dx_dim.code_type = 'DIAGNOSIS'
-- **FIXED: Use COALESCE to handle NULL source IDs for joining to dimensions.**
LEFT JOIN {{ ref('dim_provider') }} prov ON COALESCE(b.provider_src_id, 'NULL') = COALESCE(prov.src_provider_id, 'NULL')
LEFT JOIN {{ ref('dim_location') }} loc ON COALESCE(b.location_src_id, 'NULL') = COALESCE(loc.src_org_id, 'NULL')