{{ config(
  schema='SILVER_CLINICAL',
  alias='PROCEDURE',
  materialized='incremental',
  incremental_strategy='merge',
  unique_key=['record_sk'],
  on_schema_change='sync_all_columns'
) }}

with px as (
  select src_system, src_patient_id, person_sk
  from {{ ref('patient_xwalk') }}
),
ex as (
  -- encounter_xwalk has ENCOUNTER_ID; alias for join
  select
    src_system,
    encounter_id as src_encounter_id,
    encounter_sk
  from {{ ref('encounter_xwalk') }}
),

/* -------- FHIR -------- */
fhir as (
  select
    'FHIR' as src_system,
    resource_id::string        as src_procedure_id,
    patient_id::string         as src_patient_id,
    encounter_id::string       as src_encounter_id,

    upper(trim(status))        as status,

    proc_code::string          as code,
    proc_system::string        as code_system,
    {{ nullif_trim("regexp_replace(trim(regexp_replace(coalesce(proc_display,''),'\\s+',' ')),'[[:cntrl:]]','')") }} as code_display,
    {{ nullif_trim("regexp_replace(trim(regexp_replace(coalesce(code_text,''),'\\s+',' ')),'[[:cntrl:]]','')") }}       as code_text,

    {{ to_ts_safe('performed_start') }} as start_ts,
    {{ to_ts_safe('performed_end') }}   as end_ts,

    location_id::string         as location_id,
    {{ nullif_trim("regexp_replace(trim(regexp_replace(coalesce(location_display,''),'\\s+',' ')),'[[:cntrl:]]','')") }} as location_display,

    {{ nullif_trim("regexp_replace(trim(regexp_replace(coalesce(reason_display,''),'\\s+',' ')),'[[:cntrl:]]','')") }}   as reason_display,
    reason_reference_id         as reason_reference_id,

    {{ to_ts_safe('_INGESTED_TS') }}    as src__ingested_ts
  from {{ source('BRONZE_FHIR','BRONZE_FHIR_Procedure') }}
),

/* -------- CSV -------- */
csv as (
  select
    'CSV' as src_system,
    {{ mkhash([
      "'CSV'",
      "patient::string",
      "encounter::string",
      "code::string",
      "TO_VARCHAR(" ~ to_date_safe('\"START\"') ~ ")"
    ]) }}                        as src_procedure_id,

    patient::string              as src_patient_id,
    encounter::string            as src_encounter_id,

    'COMPLETED'                  as status,

    code::string                 as code,
    'http://snomed.info/sct'     as code_system,
    {{ nullif_trim("regexp_replace(trim(regexp_replace(coalesce(description,''),'\\s+',' ')),'[[:cntrl:]]','')") }} as code_display,
    null::string                 as code_text,

    {{ to_date_safe('"START"') }}::timestamp_ntz as start_ts,
    {{ to_date_safe('"STOP"') }}::timestamp_ntz  as end_ts,

    null::string                 as location_id,
    null::string                 as location_display,

    {{ nullif_trim("regexp_replace(trim(regexp_replace(coalesce(reasondescription,''),'\\s+',' ')),'[[:cntrl:]]','')") }} as reason_display,
    reasoncode::string           as reason_reference_id,

    {{ to_ts_safe('_INGESTED_TS') }} as src__ingested_ts
  from {{ source('BRONZE_CSV','BRONZE_CSV_PROCEDURES') }}
),

u as (
  select * from fhir
  union all
  select * from csv
),

joined as (
  select
    u.*,
    px.person_sk,
    ex.encounter_sk
  from u
  left join px
    on px.src_system     = u.src_system
   and px.src_patient_id = u.src_patient_id
  left join ex
    on ex.src_system       = u.src_system
   and ex.src_encounter_id = u.src_encounter_id
),

collapsed as (
  select
    {{ mkhash(["'PROC'", "src_system", "src_procedure_id"]) }} as record_sk,
    *
  from joined
)

select
  record_sk,
  person_sk,
  encounter_sk,
  src_system,
  src_procedure_id,
  src_patient_id,
  src_encounter_id,
  status,
  code, code_system, code_display, code_text,
  start_ts, end_ts,
  location_id, location_display,
  reason_display, reason_reference_id,
  src__ingested_ts
from collapsed
{{ is_incremental_newer_ts('src__ingested_ts') }}
qualify row_number() over (
  partition by src_system, src_procedure_id
  order by src__ingested_ts desc
) = 1
