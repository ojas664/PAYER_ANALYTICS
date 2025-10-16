-- models/gold/dims/dim_location.sql
{{ config(
  schema='GOLD_DIM',
  alias='DIM_LOCATION',
  materialized='table'
) }}

SELECT
  org_sk AS location_sk,
  src_org_id,
  org_name AS location_name,
  org_id_system AS location_id_system
FROM
  {{ ref('org_xwalk') }}
QUALIFY
  -- Get the most recent record for each unique org SK
  ROW_NUMBER() OVER (PARTITION BY org_sk ORDER BY src__ingested_ts DESC) = 1