{{ config(
  schema='SILVER_CLINICAL',
  alias='CONDITION',
  materialized='incremental',
  incremental_strategy='merge',
  unique_key=['record_sk'],
  on_schema_change='sync_all_columns'
) }}

with
/* ---------------- Keys ---------------- */
px as (
  select src_system, src_patient_id, person_sk
  from {{ ref('patient_xwalk') }}
),
ex as (
  select
    src_system,
    encounter_id as src_encounter_id,   -- FIX: alias to match downstream join
    encounter_sk
  from {{ ref('encounter_xwalk') }}
),

/* ---------------- FHIR ---------------- */
fhir as (
  select
    'FHIR'                              as src_system,
    resource_id::string                 as src_condition_id,
    patient_id::string                  as src_patient_id,
    encounter_id::string                as src_encounter_id,

    clinical_status_code                as clinical_status,
    verification_status_code            as verification_status,
    category_code::string               as category_code,

    condition_code::string              as code,
    condition_system                    as code_system,
    {{ nullif_trim("regexp_replace(trim(regexp_replace(coalesce(condition_display,''),'\\s+',' ')),'[[:cntrl:]]','')") }}
                                        as code_display,

    {{ to_ts_safe('onset_ts') }}        as onset_ts,
    {{ to_ts_safe('recorded_ts') }}     as recorded_ts,
    {{ to_ts_safe('abatement_ts') }}    as abatement_ts,

    {{ to_ts_safe('_INGESTED_TS') }}    as src__ingested_ts
  from {{ source('BRONZE_FHIR','BRONZE_FHIR_Condition') }}
  {% if is_incremental() %}
    where {{ to_ts_safe('_INGESTED_TS') }} >
          (select coalesce(max(src__ingested_ts),'1900-01-01') from {{ this }})
  {% endif %}
),

/* ---------------- CSV ---------------- */
csv as (
  select
    'CSV' as src_system,
    {{ mkhash([
      "'CSV'",
      "patient::string",
      "encounter::string",
      "code::string",
      "TO_VARCHAR(" ~ to_date_safe('\"START\"') ~ ")"
    ]) }}                               as src_condition_id,

    patient::string                     as src_patient_id,
    encounter::string                   as src_encounter_id,

    null::string                        as clinical_status,
    null::string                        as verification_status,
    null::string                        as category_code,

    code::string                        as code,
    null::string                        as code_system,
    {{ nullif_trim("regexp_replace(trim(regexp_replace(coalesce(description,''),'\\s+',' ')),'[[:cntrl:]]','')") }}
                                        as code_display,

    {{ to_date_safe('"START"') }}::timestamp_ntz as onset_ts,
    {{ to_date_safe('"START"') }}::timestamp_ntz as recorded_ts,
    {{ to_date_safe('"STOP"')  }}::timestamp_ntz as abatement_ts,

    {{ to_ts_safe('_INGESTED_TS') }}     as src__ingested_ts
  from {{ source('BRONZE_CSV','BRONZE_CSV_CONDITIONS') }}
  {% if is_incremental() %}
    where {{ to_ts_safe('_INGESTED_TS') }} >
          (select coalesce(max(src__ingested_ts),'1900-01-01') from {{ this }})
  {% endif %}
),

/* ---------------- HL7 ---------------- */
hl7 as (
  select
    'HL7'                               as src_system,
    diagnosis_id::string                as src_condition_id,
    patient_id::string                  as src_patient_id,
    encounter_id::string                as src_encounter_id,

    null::string                        as clinical_status,
    null::string                        as verification_status,
    coding_system                       as category_code,

    diag_code::string                   as code,
    coding_system_text                  as code_system,
    {{ nullif_trim("regexp_replace(trim(regexp_replace(coalesce(diag_text,''),'\\s+',' ')),'[[:cntrl:]]','')") }}
                                        as code_display,

    {{ to_ts_safe('diagnosis_ts_tz') }} as onset_ts,
    {{ to_ts_safe('diagnosis_ts_tz') }} as recorded_ts,
    null::timestamp_ntz                 as abatement_ts,

    {{ to_ts_safe('_INGESTED_TS') }}    as src__ingested_ts
  from {{ source('BRONZE_HL7','BRONZE_HL7_DIAGNOSIS') }}
  {% if is_incremental() %}
    where {{ to_ts_safe('_INGESTED_TS') }} >
          (select coalesce(max(src__ingested_ts),'1900-01-01') from {{ this }})
  {% endif %}
),

/* ---------------- Union ---------------- */
u as (
  select * from fhir
  union all
  select * from csv
  union all
  select * from hl7
),

/* ---------------- Attach keys ---------------- */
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

/* ---------------- Deterministic SK ---------------- */
collapsed as (
  select
    {{ mkhash(["'COND'", "src_system", "src_condition_id"]) }} as record_sk,
    *
  from joined
)

select
  record_sk,
  person_sk,
  encounter_sk,
  src_system,
  src_condition_id,
  src_patient_id,
  src_encounter_id,
  clinical_status,
  verification_status,
  category_code,
  code, code_system, code_display,
  onset_ts, recorded_ts, abatement_ts,
  src__ingested_ts
from collapsed
{{ is_incremental_newer_ts('src__ingested_ts') }}
qualify row_number() over (
  partition by src_system, src_condition_id
  order by src__ingested_ts desc
) = 1
