-- models/gold/dims/dim_payer.sql
{{ config(
  schema='GOLD_DIM',
  alias='DIM_PAYER',
  materialized='table'
) }}

SELECT
  payer_sk,
  payer_id AS src_payer_id,
  payer_name
FROM
  {{ ref('payer_xwalk') }}
QUALIFY
  -- Get the most recently ingested record for each unique payer SK to ensure we have the latest name
  ROW_NUMBER() OVER (PARTITION BY payer_sk ORDER BY src__ingested_ts DESC) = 1