{{ config(
  schema='BRONZE_FHIR',
  alias='BRONZE_FHIR_MedicationRequest',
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
  where resource_type = 'MedicationRequest'
),

ts as (
  select
    s.resource_id,
    s.r,
    {{ try_ts('s.r:"authoredOn"::string') }} as authored_on
  from src s
)

select
  /* Identifiers */
  t.resource_id                                                       as RESOURCE_ID,
  {{ fhir_ref_to_id('t.r:"subject":"reference"::string') }}           as PATIENT,
  {{ fhir_ref_to_id('t.r:"encounter":"reference"::string') }}         as ENCOUNTER,

  /* Administrative */
  t.r:"intent"::string                                                as INTENT,
  t.r:"status"::string                                                as STATUS,
  t.authored_on                                                       as AUTHORED_ON,

  /* Category (first) */
  t.r:"category"[0]:"coding"[0]:"code"::string                        as CATEGORY_CODE,
  t.r:"category"[0]:"coding"[0]:"system"::string                      as CATEGORY_SYSTEM,
  t.r:"category"[0]:"coding"[0]:"display"::string                     as CATEGORY_DISPLAY,
  t.r:"category"[0]:"text"::string                                    as CATEGORY_TEXT,

  /* Medication (prefer CodeableConcept; also expose Reference if present) */
  t.r:"medicationCodeableConcept":"coding"[0]:"code"::string          as MEDICATION_CODE,
  t.r:"medicationCodeableConcept":"coding"[0]:"system"::string        as MEDICATION_SYSTEM,
  t.r:"medicationCodeableConcept":"coding"[0]:"display"::string       as MEDICATION_DISPLAY,
  t.r:"medicationCodeableConcept":"text"::string                      as MEDICATION_TEXT,
  {{ fhir_ref_to_id('t.r:"medicationReference":"reference"::string') }} as MEDICATION_REF_ID,

  /* Reason (first) */
  t.r:"reasonCode"[0]:"coding"[0]:"code"::string                      as REASON_CODE,
  t.r:"reasonCode"[0]:"coding"[0]:"system"::string                    as REASON_SYSTEM,
  t.r:"reasonCode"[0]:"coding"[0]:"display"::string                   as REASON_DISPLAY,
  t.r:"reasonCode"[0]:"text"::string                                  as REASON_TEXT,
  {{ fhir_ref_to_id('t.r:"reasonReference"[0]:"reference"::string') }} as REASON_REF_ID,
  t.r:"reasonReference"[0]:"display"::string                          as REASON_REF_DISPLAY,

  /* Requester */
  {{ fhir_ref_to_id('t.r:"requester":"reference"::string') }}         as REQUESTER_ID,
  t.r:"requester":"display"::string                                   as REQUESTER_DISPLAY,

  /* -------- DosageInstruction (first) -------- */
  t.r:"dosageInstruction"[0]:"sequence"::int                          as DOSAGE_SEQUENCE,
  t.r:"dosageInstruction"[0]:"text"::string                           as DOSAGE_TEXT,
  t.r:"dosageInstruction"[0]:"asNeededBoolean"::boolean               as AS_NEEDED,

  /* Timing.repeat */
  t.r:"dosageInstruction"[0]:"timing":"repeat":"frequency"::int       as DOSE_FREQUENCY,
  t.r:"dosageInstruction"[0]:"timing":"repeat":"period"::float        as DOSE_PERIOD,
  t.r:"dosageInstruction"[0]:"timing":"repeat":"periodUnit"::string   as DOSE_PERIOD_UNIT,

  /* DoseAndRate[0] → type + quantity */
  t.r:"dosageInstruction"[0]:"doseAndRate"[0]:"type":"coding"[0]:"code"::string    as DOSE_TYPE_CODE,
  t.r:"dosageInstruction"[0]:"doseAndRate"[0]:"type":"coding"[0]:"display"::string as DOSE_TYPE_DISPLAY,
  t.r:"dosageInstruction"[0]:"doseAndRate"[0]:"type":"coding"[0]:"system"::string  as DOSE_TYPE_SYSTEM,
  t.r:"dosageInstruction"[0]:"doseAndRate"[0]:"doseQuantity":"value"::float        as DOSE_QTY_VALUE,
  t.r:"dosageInstruction"[0]:"doseAndRate"[0]:"doseQuantity":"unit"::string        as DOSE_QTY_UNIT,
  t.r:"dosageInstruction"[0]:"doseAndRate"[0]:"doseQuantity":"system"::string      as DOSE_QTY_SYSTEM,
  t.r:"dosageInstruction"[0]:"doseAndRate"[0]:"doseQuantity":"code"::string        as DOSE_QTY_CODE,

  /* AdditionalInstruction[0] */
  t.r:"dosageInstruction"[0]:"additionalInstruction"[0]:"coding"[0]:"code"::string    as ADDL_INSTR_CODE,
  t.r:"dosageInstruction"[0]:"additionalInstruction"[0]:"coding"[0]:"display"::string as ADDL_INSTR_DISPLAY,
  t.r:"dosageInstruction"[0]:"additionalInstruction"[0]:"coding"[0]:"system"::string  as ADDL_INSTR_SYSTEM,
  t.r:"dosageInstruction"[0]:"additionalInstruction"[0]:"text"::string                as ADDL_INSTR_TEXT,

  current_timestamp()                                                 as _INGESTED_TS

from ts t
{% if is_incremental() %}
where t.resource_id not in (select RESOURCE_ID from {{ this }})
{% endif %}
