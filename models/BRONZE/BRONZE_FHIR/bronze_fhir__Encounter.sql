{{ config(
  schema='BRONZE_FHIR',
  alias='BRONZE_FHIR_Encounter',
  materialized='incremental',
  unique_key='encounter_id',
  incremental_strategy='merge',
  on_schema_change='append_new_columns'
) }}

with src as (
  select
    resource_id,
    raw_resource:"resource" as r,
    load_ts,
    src_file
  from {{ ref('fhir_raw_entry') }}
  where resource_type = 'Encounter'
)

select
  -- keys
  resource_id                                                     as encounter_id,
  {{ fhir_ref_to_id('r:"subject":"reference"::string') }}         as patient_id,

  -- subject
  r:"subject":"display"::string                                   as subject_display,
  r:"subject":"reference"::string                                 as subject_reference,

  -- status
  r:"status"::string                                              as status,

  -- class (handle object or array-of-object)
  coalesce(r:"class":"code"::string,   r:"class"[0]:"code"::string)     as class_code,
  coalesce(r:"class":"system"::string, r:"class"[0]:"system"::string)   as class_system,

  -- type (first CodeableConcept / first coding)
  r:"type"[0]:"coding"[0]:"code"::string                          as type_code,
  r:"type"[0]:"coding"[0]:"display"::string                       as type_display,
  r:"type"[0]:"coding"[0]:"system"::string                        as type_system,
  r:"type"[0]:"text"::string                                      as type_text,

  -- identifier (first)
  r:"identifier"[0]:"use"::string                                 as identifier_use,
  r:"identifier"[0]:"system"::string                              as identifier_system,
  r:"identifier"[0]:"value"::string                               as identifier_value,

  -- encounter period
  try_to_timestamp_ntz(r:"period":"start"::string)                as period_start_ts,
  try_to_timestamp_ntz(r:"period":"end"::string)                  as period_end_ts,

  -- serviceProvider
  r:"serviceProvider":"display"::string                           as service_provider_display,
  {{ fhir_ref_to_id('r:"serviceProvider":"reference"::string') }} as service_provider_id,

  -- location (first)
  r:"location"[0]:"location":"display"::string                    as location_display,
  {{ fhir_ref_to_id('r:"location"[0]:"location":"reference"::string') }} as location_id,

  -- participant[0]
  r:"participant"[0]:"individual":"display"::string               as participant_individual_display,
  {{ fhir_ref_to_id('r:"participant"[0]:"individual":"reference"::string') }} as participant_individual_id,
  try_to_timestamp_ntz(r:"participant"[0]:"period":"start"::string) as participant_period_start_ts,
  try_to_timestamp_ntz(r:"participant"[0]:"period":"end"::string)   as participant_period_end_ts,

  -- participant[0].type[0]
  r:"participant"[0]:"type"[0]:"coding"[0]:"code"::string         as participant_type_code,
  r:"participant"[0]:"type"[0]:"coding"[0]:"display"::string      as participant_type_display,
  r:"participant"[0]:"type"[0]:"coding"[0]:"system"::string       as participant_type_system,
  r:"participant"[0]:"type"[0]:"text"::string                     as participant_type_text,

  -- reasonCode[0]
  r:"reasonCode"[0]:"coding"[0]:"code"::string                    as reason_code,
  r:"reasonCode"[0]:"coding"[0]:"display"::string                 as reason_display,
  r:"reasonCode"[0]:"coding"[0]:"system"::string                  as reason_system,

  -- hospitalization.dischargeDisposition
  r:"hospitalization":"dischargeDisposition":"coding"[0]:"code"::string    as discharge_code,
  r:"hospitalization":"dischargeDisposition":"coding"[0]:"display"::string as discharge_display,
  r:"hospitalization":"dischargeDisposition":"coding"[0]:"system"::string  as discharge_system,
  r:"hospitalization":"dischargeDisposition":"text"::string                as discharge_text,

  -- audit
  current_timestamp()::timestamp_ntz                               as _INGESTED_TS

from src

qualify row_number() over (
  partition by resource_id
  order by load_ts desc, src_file desc
) = 1

{% if is_incremental() %}
  and resource_id not in (select encounter_id from {{ this }})
{% endif %}
