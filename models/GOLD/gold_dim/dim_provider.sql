-- models/gold/dims/dim_provider.sql
{{ config(
  schema='GOLD_DIM',
  alias='DIM_PROVIDER',
  materialized='table'
) }}

SELECT
  provider_sk,
  src_provider_id,
  provider_name,
  npi_value AS npi
FROM
  {{ ref('provider_xwalk') }}
QUALIFY
  -- Get the most recent record for each unique provider SK
  ROW_NUMBER() OVER (PARTITION BY provider_sk ORDER BY src__ingested_ts DESC) = 1