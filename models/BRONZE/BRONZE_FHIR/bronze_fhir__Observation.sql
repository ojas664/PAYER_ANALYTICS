{{ config(
  schema='BRONZE_FHIR',
  alias='BRONZE_FHIR_Observation',
  materialized='incremental',
  unique_key='RESOURCE_ID',
  incremental_strategy='merge',
  on_schema_change='append_new_columns'
) }}

with src as (
  select
    resource_id,
    raw_resource:"resource" as r
  from {{ ref('fhir_raw_entry') }}
  where resource_type = 'Observation'
),

ts as (
  select
    s.resource_id,
    s.r,
    {{ try_ts('s.r:"effectiveDateTime"::string') }} as effective_ts,
    {{ try_ts('s.r:"issued"::string') }}            as issued_ts
  from src s
)

select
  /* Identifiers */
  t.resource_id                                                       as RESOURCE_ID,
  {{ fhir_ref_to_id('t.r:"subject":"reference"::string') }}           as PATIENT,
  {{ fhir_ref_to_id('t.r:"encounter":"reference"::string') }}         as ENCOUNTER,

  /* Timestamps (TIMESTAMP_NTZ; format in your BI layer if needed) */
  t.effective_ts                                                      as EFFECTIVE_TS,
  t.issued_ts                                                         as ISSUED_TS,

  /* Status */
  t.r:"status"::string                                                as STATUS,

  /* Category (first category.coding[0]) */
  t.r:"category"[0]:"coding"[0]:"code"::string                        as CATEGORY_CODE,
  t.r:"category"[0]:"coding"[0]:"system"::string                      as CATEGORY_SYSTEM,
  t.r:"category"[0]:"coding"[0]:"display"::string                     as CATEGORY_DISPLAY,

  /* Headline code (code.coding[0]) */
  t.r:"code":"coding"[0]:"code"::string                               as CODE,
  t.r:"code":"coding"[0]:"system"::string                             as SYSTEM,
  t.r:"code":"coding"[0]:"display"::string                            as DESCRIPTION,

  /* Parent value[x] (handles Quantity, CodeableConcept, String) */
  t.r:"valueQuantity":"value"::float                                  as VALUE_NUMERIC,
  t.r:"valueQuantity":"unit"::string                                  as VALUE_UNIT,
  t.r:"valueCodeableConcept":"coding"[0]:"code"::string               as VALUE_CODE,
  t.r:"valueCodeableConcept":"coding"[0]:"system"::string             as VALUE_SYSTEM,
  coalesce(
    t.r:"valueCodeableConcept":"text"::string,
    t.r:"valueString"::string
  )                                                                   as VALUE_TEXT,

  /* -------------------- COMPONENT 1 -------------------- */
  t.r:"component"[0]:"code":"coding"[0]:"code"::string                as COMPONENT1_CODE,
  t.r:"component"[0]:"code":"coding"[0]:"system"::string              as COMPONENT1_SYSTEM,
  t.r:"component"[0]:"code":"coding"[0]:"display"::string             as COMPONENT1_DISPLAY,
  t.r:"component"[0]:"valueQuantity":"value"::float                   as COMPONENT1_VALUE_NUMERIC,
  t.r:"component"[0]:"valueQuantity":"unit"::string                   as COMPONENT1_VALUE_UNIT,
  t.r:"component"[0]:"valueCodeableConcept":"coding"[0]:"code"::string   as COMPONENT1_VALUE_CODE,
  t.r:"component"[0]:"valueCodeableConcept":"coding"[0]:"system"::string as COMPONENT1_VALUE_SYSTEM,
  coalesce(
    t.r:"component"[0]:"valueCodeableConcept":"text"::string,
    t.r:"component"[0]:"valueString"::string
  )                                                                   as COMPONENT1_VALUE_TEXT,

  /* -------------------- COMPONENT 2 -------------------- */
  t.r:"component"[1]:"code":"coding"[0]:"code"::string                as COMPONENT2_CODE,
  t.r:"component"[1]:"code":"coding"[0]:"system"::string              as COMPONENT2_SYSTEM,
  t.r:"component"[1]:"code":"coding"[0]:"display"::string             as COMPONENT2_DISPLAY,
  t.r:"component"[1]:"valueQuantity":"value"::float                   as COMPONENT2_VALUE_NUMERIC,
  t.r:"component"[1]:"valueQuantity":"unit"::string                   as COMPONENT2_VALUE_UNIT,
  t.r:"component"[1]:"valueCodeableConcept":"coding"[0]:"code"::string   as COMPONENT2_VALUE_CODE,
  t.r:"component"[1]:"valueCodeableConcept":"coding"[0]:"system"::string as COMPONENT2_VALUE_SYSTEM,
  coalesce(
    t.r:"component"[1]:"valueCodeableConcept":"text"::string,
    t.r:"component"[1]:"valueString"::string
  )                                                                   as COMPONENT2_VALUE_TEXT,

  /* -------------------- COMPONENT 3 -------------------- */
  t.r:"component"[2]:"code":"coding"[0]:"code"::string                as COMPONENT3_CODE,
  t.r:"component"[2]:"code":"coding"[0]:"system"::string              as COMPONENT3_SYSTEM,
  t.r:"component"[2]:"code":"coding"[0]:"display"::string             as COMPONENT3_DISPLAY,
  t.r:"component"[2]:"valueQuantity":"value"::float                   as COMPONENT3_VALUE_NUMERIC,
  t.r:"component"[2]:"valueQuantity":"unit"::string                   as COMPONENT3_VALUE_UNIT,
  t.r:"component"[2]:"valueCodeableConcept":"coding"[0]:"code"::string   as COMPONENT3_VALUE_CODE,
  t.r:"component"[2]:"valueCodeableConcept":"coding"[0]:"system"::string as COMPONENT3_VALUE_SYSTEM,
  coalesce(
    t.r:"component"[2]:"valueCodeableConcept":"text"::string,
    t.r:"component"[2]:"valueString"::string
  )                                                                   as COMPONENT3_VALUE_TEXT,

  /* -------------------- COMPONENT 4 -------------------- */
  t.r:"component"[3]:"code":"coding"[0]:"code"::string                as COMPONENT4_CODE,
  t.r:"component"[3]:"code":"coding"[0]:"system"::string              as COMPONENT4_SYSTEM,
  t.r:"component"[3]:"code":"coding"[0]:"display"::string             as COMPONENT4_DISPLAY,
  t.r:"component"[3]:"valueQuantity":"value"::float                   as COMPONENT4_VALUE_NUMERIC,
  t.r:"component"[3]:"valueQuantity":"unit"::string                   as COMPONENT4_VALUE_UNIT,
  t.r:"component"[3]:"valueCodeableConcept":"coding"[0]:"code"::string   as COMPONENT4_VALUE_CODE,
  t.r:"component"[3]:"valueCodeableConcept":"coding"[0]:"system"::string as COMPONENT4_VALUE_SYSTEM,
  coalesce(
    t.r:"component"[3]:"valueCodeableConcept":"text"::string,
    t.r:"component"[3]:"valueString"::string
  )                                                                   as COMPONENT4_VALUE_TEXT,

  /* -------------------- COMPONENT 5 -------------------- */
  t.r:"component"[4]:"code":"coding"[0]:"code"::string                as COMPONENT5_CODE,
  t.r:"component"[4]:"code":"coding"[0]:"system"::string              as COMPONENT5_SYSTEM,
  t.r:"component"[4]:"code":"coding"[0]:"display"::string             as COMPONENT5_DISPLAY,
  t.r:"component"[4]:"valueQuantity":"value"::float                   as COMPONENT5_VALUE_NUMERIC,
  t.r:"component"[4]:"valueQuantity":"unit"::string                   as COMPONENT5_VALUE_UNIT,
  t.r:"component"[4]:"valueCodeableConcept":"coding"[0]:"code"::string   as COMPONENT5_VALUE_CODE,
  t.r:"component"[4]:"valueCodeableConcept":"coding"[0]:"system"::string as COMPONENT5_VALUE_SYSTEM,
  coalesce(
    t.r:"component"[4]:"valueCodeableConcept":"text"::string,
    t.r:"component"[4]:"valueString"::string
  )                                                                   as COMPONENT5_VALUE_TEXT,

  current_timestamp()                                                 as _INGESTED_TS

from ts t
{% if is_incremental() %}
where t.resource_id not in (select RESOURCE_ID from {{ this }})
{% endif %}
