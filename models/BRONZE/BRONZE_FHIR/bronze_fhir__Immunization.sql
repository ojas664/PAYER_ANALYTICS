{{ config(
  schema='BRONZE_FHIR',
  alias='BRONZE_FHIR_Immunization',
  materialized='incremental',
  unique_key='resource_id',
  incremental_strategy='merge',
  on_schema_change='append_new_columns'
) }}

with src as (
  select
    resource_id,
    raw_resource:"resource" as r
  from {{ ref('fhir_raw_entry') }}
  where resource_type = 'Immunization'
)

select
  resource_id,

  -- References
  {{ fhir_ref_to_id('r:"patient":"reference"::string') }}     as patient_id,
  {{ fhir_ref_to_id('r:"encounter":"reference"::string') }}   as encounter_id,

  -- Core fields
  r:"status"::string                                          as status,
  try_to_timestamp_ntz(r:"occurrenceDateTime"::string)        as occurrence_ts,
  r:"primarySource"::boolean                                   as primary_source,

  -- Vaccine (CVX)
  r:"vaccineCode":"coding"[0]:"code"::string                  as cvx_code,
  r:"vaccineCode":"coding"[0]:"system"::string                as cvx_system,
  r:"vaccineCode":"coding"[0]:"display"::string               as vaccine_display,
  r:"vaccineCode":"text"::string                              as vaccine_text,

  -- Location
  {{ fhir_ref_to_id('r:"location":"reference"::string') }}    as location_id,
  r:"location":"display"::string                              as location_display,

  -- audit timestamp
  current_timestamp()::timestamp_ntz                          as _INGESTED_TS

from src

{% if is_incremental() %}
  where resource_id not in (select resource_id from {{ this }})
{% endif %}
