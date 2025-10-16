{{ config(
  schema='BRONZE_FHIR',
  alias='BRONZE_FHIR_DiagnosticReport',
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
  where resource_type = 'DiagnosticReport'
)

select
  resource_id,

  -- References
  {{ fhir_ref_to_id('r:"subject":"reference"::string') }}    as patient_id,
  {{ fhir_ref_to_id('r:"encounter":"reference"::string') }}  as encounter_id,

  -- Status
  r:"status"::string                                         as status,

  -- Category (first coding)
  r:"category"[0]:"coding"[0]:"code"::string                 as category_code,
  r:"category"[0]:"coding"[0]:"system"::string               as category_system,
  r:"category"[0]:"coding"[0]:"display"::string              as category_display,

  -- Report code (first coding) + text
  r:"code":"coding"[0]:"code"::string                        as report_code,
  r:"code":"coding"[0]:"system"::string                      as report_code_system,
  r:"code":"coding"[0]:"display"::string                     as report_code_display,
  r:"code":"text"::string                                    as report_code_text,

  -- Dates
  try_to_timestamp_ntz(r:"effectiveDateTime"::string)        as effective_ts,
  try_to_timestamp_ntz(r:"issued"::string)                   as issued_ts,

  -- Performer (first)
  {{ fhir_ref_to_id('r:"performer"[0]:"reference"::string') }} as performer_id,
  r:"performer"[0]:"display"::string                         as performer_display,

  -- Results (Observations referenced)
  array_size(r:"result")::int                                as result_count,
  {{ fhir_ref_to_id('r:"result"[0]:"reference"::string') }}  as first_result_observation_id,
  r:"result"[0]:"display"::string                            as first_result_display,

  -- Presented form (attachment)
  r:"presentedForm"[0]:"contentType"::string                 as presented_content_type,
  r:"presentedForm"[0]:"data"::string                        as presented_data_base64,

  -- Audit
  current_timestamp()::timestamp_ntz                         as _INGESTED_TS

from src

{% if is_incremental() %}
  where resource_id not in (select resource_id from {{ this }})
{% endif %}
