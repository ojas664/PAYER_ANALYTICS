{{ config(schema='BRONZE_FHIR', alias='BRONZE_FHIR_Provenance', materialized='incremental',
          unique_key='resource_id', incremental_strategy='merge') }}

with src as (
  select * from {{ ref('fhir_raw_entry') }}
  where resource_type = 'Provenance'
)
select
  resource_id,
  {{ try_ts('raw_resource:"resource":"recorded"::string') }} as recorded_ts,
  array_size(raw_resource:"resource":"agent")::int                                as agent_count,
  raw_resource:"resource":"agent"[0]:"type":"coding"[0]:"code"::string            as first_agent_type,
  raw_resource:"resource":"agent"[0]:"who":"reference"::string                    as first_agent_who_ref,
  {{ fhir_ref_to_id('raw_resource:"resource":"target"[0]:"reference"::string') }} as first_target_id,
  array_size(raw_resource:"resource":"target")::int                               as target_count,
  current_timestamp()                                   as _INGESTED_TS
from src
{% if is_incremental() %} where resource_id not in (select resource_id from {{ this }}) {% endif %}