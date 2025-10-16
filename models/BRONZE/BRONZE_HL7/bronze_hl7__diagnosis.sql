{{ config(
    schema='BRONZE_HL7',
    alias='BRONZE_HL7_Diagnosis',
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='diagnosis_id',
    on_schema_change='append_new_columns'
) }}

with src as (
  select
    raw:diagnosis_id::string       as diagnosis_id,
    raw:patient_id::string         as patient_id,
    raw:encounter_id::string       as encounter_id,
    raw:diag_code::string          as diag_code,
    raw:diag_text::string          as diag_text,
    raw:coding_system::string      as coding_system,
    raw:coding_system_text::string as coding_system_text,
    raw:diag_type::string          as diag_type,
    {{ tz("raw:diagnosis_ts::string") }} as diagnosis_ts_tz,
    raw:diag_priority::string      as diag_priority,
    {{ tz("raw:source_msg_ts::string") }} as source_msg_ts_tz,
    src_file, load_ts
  from {{ source('raw_hl7','diagnosis_raw') }}
),
ranked as (
  select *,
         row_number() over (partition by diagnosis_id order by load_ts desc, src_file desc) rn
  from src
)
select
  diagnosis_id, patient_id, encounter_id, diag_code, diag_text,
  coding_system, coding_system_text, diag_type, diagnosis_ts_tz, diag_priority,
  current_timestamp() as _INGESTED_TS
from ranked
where rn = 1
