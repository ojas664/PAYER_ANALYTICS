{{ config(
  schema='BRONZE_FHIR',
  alias='BRONZE_FHIR_ImagingStudy',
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
  where resource_type = 'ImagingStudy'
)

select
  resource_id,

  -- References
  {{ fhir_ref_to_id('r:"subject":"reference"::string') }}    as patient_id,
  {{ fhir_ref_to_id('r:"encounter":"reference"::string') }}  as encounter_id,

  -- Study-level
  r:"status"::string                                         as status,
  try_to_timestamp_ntz(r:"started"::string)                  as started_ts,
  r:"numberOfSeries"::int                                    as number_of_series,
  r:"numberOfInstances"::int                                 as number_of_instances,

  -- Identifier (first)
  r:"identifier"[0]:"use"::string                            as identifier_use,
  r:"identifier"[0]:"system"::string                         as identifier_system,
  r:"identifier"[0]:"value"::string                          as identifier_value,

  -- Procedure (first)
  r:"procedureCode"[0]:"text"::string                        as procedure_text,
  r:"procedureCode"[0]:"coding"[0]:"code"::string            as procedure_code,
  r:"procedureCode"[0]:"coding"[0]:"system"::string          as procedure_system,
  r:"procedureCode"[0]:"coding"[0]:"display"::string         as procedure_display,

  -- Location
  r:"location":"display"::string                             as location_display,
  {{ fhir_ref_to_id('r:"location":"reference"::string') }}   as location_id,

  -- Series (first)
  r:"series"[0]:"uid"::string                                as series_uid,
  r:"series"[0]:"number"::int                                as series_number,
  try_to_timestamp_ntz(r:"series"[0]:"started"::string)      as series_started_ts,
  r:"series"[0]:"numberOfInstances"::int                     as series_number_of_instances,
  r:"series"[0]:"modality":"code"::string                    as series_modality_code,
  r:"series"[0]:"modality":"system"::string                  as series_modality_system,
  r:"series"[0]:"modality":"display"::string                 as series_modality_display,
  r:"series"[0]:"bodySite":"code"::string                    as series_body_site_code,
  r:"series"[0]:"bodySite":"system"::string                  as series_body_site_system,
  r:"series"[0]:"bodySite":"display"::string                 as series_body_site_display,

  -- Instance (first of first series)
  r:"series"[0]:"instance"[0]:"uid"::string                  as instance_uid,
  r:"series"[0]:"instance"[0]:"number"::int                  as instance_number,
  r:"series"[0]:"instance"[0]:"title"::string                as instance_title,
  r:"series"[0]:"instance"[0]:"sopClass":"code"::string      as instance_sop_class_code,
  r:"series"[0]:"instance"[0]:"sopClass":"system"::string    as instance_sop_class_system,

  -- Audit
  current_timestamp()::timestamp_ntz                         as _INGESTED_TS

from src

{% if is_incremental() %}
  where resource_id not in (select resource_id from {{ this }})
{% endif %}
