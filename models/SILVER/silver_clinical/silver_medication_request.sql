{{ config(
  schema='SILVER_CLINICAL',
  alias='MEDICATION_REQUEST',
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
  -- FIX: encounter_xwalk exposes ENCOUNTER_ID; alias to src_encounter_id for the join
  select
    src_system,
    encounter_id as src_encounter_id,
    encounter_sk
  from {{ ref('encounter_xwalk') }}
),

{% if is_incremental() %}
last_run as (
  select coalesce(max(src__ingested_ts), to_timestamp_ntz('1900-01-01')) as max_ingested_ts
  from {{ this }}
),
{% endif %}

/* -------- FHIR MedicationRequest -------- */
fhir as (
  select
    'FHIR'                                                as src_system,
    nullif(trim(resource_id::string), '')                 as src_request_id,
    nullif(trim(patient::string), '')                     as src_patient_id,
    nullif(trim(encounter::string), '')                   as src_encounter_id,

    upper(trim(intent))                                   as intent,
    upper(trim(status))                                   as status,
    {{ to_ts_safe('authored_on') }}                       as authored_ts,

    /* category */
    nullif(trim(category_code), '')                       as category_code,
    nullif(trim(category_system), '')                     as category_system,
    category_display                                      as category_display,
    category_text                                         as category_text,

    /* medication */
    nullif(trim(medication_code::string), '')             as medication_code,
    nullif(trim(medication_system::string), '')           as medication_system,
    {{ nullif_trim("regexp_replace(trim(regexp_replace(coalesce(medication_display,''),'\\s+',' ')),'[[:cntrl:]]','')") }} as medication_display,
    {{ nullif_trim("regexp_replace(trim(regexp_replace(coalesce(medication_text,''),'\\s+',' ')),'[[:cntrl:]]','')") }}     as medication_text,

    /* reason (codes + references if present) */
    nullif(trim(reason_code), '')                         as reason_code,
    nullif(trim(reason_system), '')                       as reason_system,
    {{ nullif_trim("regexp_replace(trim(regexp_replace(coalesce(reason_display,''),'\\s+',' ')),'[[:cntrl:]]','')") }} as reason_display,
    {{ nullif_trim("regexp_replace(trim(regexp_replace(coalesce(reason_text,''),'\\s+',' ')),'[[:cntrl:]]','')") }}     as reason_text,
    nullif(trim(reason_ref_id), '')                       as reason_ref_id,
    {{ nullif_trim("regexp_replace(trim(regexp_replace(coalesce(reason_ref_display,''),'\\s+',' ')),'[[:cntrl:]]','')") }} as reason_ref_display,

    /* requester */
    nullif(trim(requester_id), '')                        as requester_id,
    {{ nullif_trim("regexp_replace(trim(regexp_replace(coalesce(requester_display,''),'\\s+',' ')),'[[:cntrl:]]','')") }} as requester_display,

    /* dosage */
    try_to_number(dosage_sequence)                        as dosage_sequence,
    {{ nullif_trim("regexp_replace(trim(regexp_replace(coalesce(dosage_text,''),'\\s+',' ')),'[[:cntrl:]]','')") }} as dosage_text,
    -- as_needed to boolean
    case
      when upper(coalesce(as_needed::string,'')) in ('1','TRUE','T','Y','YES') then true
      when upper(coalesce(as_needed::string,'')) in ('0','FALSE','F','N','NO') then false
      else null
    end                                                   as as_needed,
    to_number(dose_frequency)                             as dose_frequency,
    try_to_double(dose_period)                            as dose_period,
    {{ nullif_trim('dose_period_unit') }}                 as dose_period_unit,

    nullif(trim(dose_type_code::string), '')              as dose_type_code,
    {{ nullif_trim('dose_type_display') }}                as dose_type_display,
    dose_type_system                                      as dose_type_system,

    try_to_double(dose_qty_value)                         as dose_qty_value,
    {{ nullif_trim('dose_qty_unit') }}                    as dose_qty_unit,
    nullif(trim(dose_qty_system), '')                     as dose_qty_system,
    nullif(trim(dose_qty_code), '')                       as dose_qty_code,

    nullif(trim(addl_instr_code::string), '')             as addl_instr_code,
    {{ nullif_trim("regexp_replace(trim(regexp_replace(coalesce(addl_instr_display,''),'\\s+',' ')),'[[:cntrl:]]','')") }} as addl_instr_display,
    addl_instr_system                                     as addl_instr_system,
    {{ nullif_trim("regexp_replace(trim(regexp_replace(coalesce(addl_instr_text,''),'\\s+',' ')),'[[:cntrl:]]','')") }}     as addl_instr_text,

    {{ to_ts_safe('_INGESTED_TS') }}                      as src__ingested_ts
  from {{ source('BRONZE_FHIR','BRONZE_FHIR_MedicationRequest') }}
  {% if is_incremental() %}
  cross join last_run
  where {{ to_ts_safe('_INGESTED_TS') }} > last_run.max_ingested_ts
  {% endif %}
),

u as (select * from fhir),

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
    {{ mkhash(["'MRX'", "src_system", "src_request_id"]) }} as record_sk,
    *
  from joined
)

select
  record_sk,
  person_sk,
  encounter_sk,
  src_system,
  src_request_id,
  src_patient_id,
  src_encounter_id,
  authored_ts,
  intent,
  status,

  -- category
  category_code, category_system, category_display, category_text,

  -- medication
  medication_code, medication_system, medication_display, medication_text,

  -- reason
  reason_code, reason_system, reason_display, reason_text,
  reason_ref_id, reason_ref_display,

  -- requester
  requester_id, requester_display,

  -- dosage
  dosage_sequence, dosage_text, as_needed,
  dose_frequency, dose_period, dose_period_unit,
  dose_type_code, dose_type_display, dose_type_system,
  dose_qty_value, dose_qty_unit, dose_qty_system, dose_qty_code,
  addl_instr_code, addl_instr_display, addl_instr_system, addl_instr_text,

  src__ingested_ts
from collapsed
qualify row_number() over (
  partition by src_system, src_request_id
  order by src__ingested_ts desc
) = 1
