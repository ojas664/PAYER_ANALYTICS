{{ config(
    schema='BRONZE_FHIR',
    alias='BRONZE_FHIR_DocumentReference',
    materialized='incremental',
    unique_key='resource_id',
    incremental_strategy='merge'
) }}

with src as (
  select *
  from {{ ref('fhir_raw_entry') }}
  where resource_type = 'DocumentReference'
)

select
  -- Keys
  resource_id,
  {{ fhir_ref_to_id('raw_resource:"resource":"subject":"reference"::string') }}               as patient_id,

  -- Status / dates
  raw_resource:"resource":"status"::string                                                    as status,
  try_to_timestamp_ntz(raw_resource:"resource":"date"::string)                                as doc_date,

  -- Type (primary & secondary coding)
  raw_resource:"resource":"type":"coding"[0]:"code"::string                                   as type_code_1,
  raw_resource:"resource":"type":"coding"[0]:"display"::string                                as type_display_1,
  raw_resource:"resource":"type":"coding"[0]:"system"::string                                 as type_system_1,
  raw_resource:"resource":"type":"coding"[1]:"code"::string                                   as type_code_2,
  raw_resource:"resource":"type":"coding"[1]:"display"::string                                as type_display_2,
  raw_resource:"resource":"type":"coding"[1]:"system"::string                                 as type_system_2,

  -- Category (first)
  raw_resource:"resource":"category"[0]:"coding"[0]:"code"::string                            as category_code,
  raw_resource:"resource":"category"[0]:"coding"[0]:"display"::string                         as category_display,
  raw_resource:"resource":"category"[0]:"coding"[0]:"system"::string                          as category_system,

  -- Context period + encounter
  try_to_timestamp_ntz(raw_resource:"resource":"context":"period":"start"::string)            as ctx_start,
  try_to_timestamp_ntz(raw_resource:"resource":"context":"period":"end"::string)              as ctx_end,
  -- encounter reference may be array or single
  coalesce(
    raw_resource:"resource":"context":"encounter"[0]:"reference"::string,
    raw_resource:"resource":"context":"encounter":"reference"::string
  )                                                                                           as encounter_reference,
  coalesce(
    {{ fhir_ref_to_id('raw_resource:"resource":"context":"encounter"[0]:"reference"::string') }},
    {{ fhir_ref_to_id('raw_resource:"resource":"context":"encounter":"reference"::string') }}
  )                                                                                           as encounter_id,

  -- Subject (keep raw ref too if you want lineage)
  raw_resource:"resource":"subject":"reference"::string                                       as subject_reference,

  -- Author (first)
  raw_resource:"resource":"author"[0]:"display"::string                                       as author_display,
  raw_resource:"resource":"author"[0]:"reference"::string                                     as author_reference,
  {{ fhir_ref_to_id('raw_resource:"resource":"author"[0]:"reference"::string') }}             as author_id,

  -- Custodian
  raw_resource:"resource":"custodian":"display"::string                                       as custodian_display,
  raw_resource:"resource":"custodian":"reference"::string                                     as custodian_reference,
  {{ fhir_ref_to_id('raw_resource:"resource":"custodian":"reference"::string') }}             as custodian_id,

  -- Identifier (first)
  raw_resource:"resource":"identifier"[0]:"system"::string                                    as identifier_system_1,
  raw_resource:"resource":"identifier"[0]:"value"::string                                     as identifier_value_1,

  -- Meta profile (first)
  raw_resource:"resource":"meta":"profile"[0]::string                                         as meta_profile_1,

  -- Content (first)
  raw_resource:"resource":"content"[0]:"attachment":"contentType"::string                     as content_type,
  raw_resource:"resource":"content"[0]:"attachment":"data"::string                            as content_base64,
  raw_resource:"resource":"content"[0]:"format":"code"::string                                as content_format_code,
  raw_resource:"resource":"content"[0]:"format":"display"::string                             as content_format_display,
  raw_resource:"resource":"content"[0]:"format":"system"::string                              as content_format_system,

  current_timestamp()                                                                          as _INGESTED_TS
from src

{% if is_incremental() %}
  where resource_id not in (select resource_id from {{ this }})
{% endif %}
