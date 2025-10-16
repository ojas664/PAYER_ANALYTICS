{{ config(
  schema='SILVER_CLINICAL',
  alias='OBSERVATION',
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

{% set NUM_RE = "[-+]?[0-9]*\\.?[0-9]+" %}
{% set OP_RE  = "^[<>]=?" %}

/* -------- FHIR -------- */
fhir as (
  select
    'FHIR'                                        as src_system,
    resource_id::string                           as src_observation_id,
    patient::string                               as src_patient_id,
    encounter::string                             as src_encounter_id,
    {{ to_ts_safe('effective_ts') }}              as effective_ts,
    {{ to_ts_safe('issued_ts') }}                 as issued_ts,
    upper(trim(status))                           as status,
    category_code::string                         as category_code,
    category_system::string                       as category_system,
    category_display                              as category_display,
    code::string                                  as code,
    system::string                                as code_system,
    {{ nullif_trim("regexp_replace(trim(regexp_replace(coalesce(description,''),'\\s+',' ')),'[[:cntrl:]]','')") }} as code_display,
    to_varchar(value_numeric)                     as value_raw,
    regexp_substr(to_varchar(value_numeric), '{{ OP_RE }}') as value_operator,
    try_to_double(regexp_substr(to_varchar(value_numeric), '{{ NUM_RE }}')) as value_numeric,
    {{ nullif_trim('value_unit') }}               as value_unit,
    value_code                                    as value_code,
    value_system                                  as value_system,
    {{ nullif_trim("regexp_replace(trim(regexp_replace(coalesce(value_text,''),'\\s+',' ')),'[[:cntrl:]]','')") }} as value_text,
    /* align with HL7 extras */
    cast(null as string)                          as ref_range_text,
    cast(null as string)                          as abnormal_flag,
    {{ to_ts_safe('_INGESTED_TS') }}              as src__ingested_ts
  from {{ source('BRONZE_FHIR','BRONZE_FHIR_Observation') }}
  {% if is_incremental() %}
  cross join last_run
  where {{ to_ts_safe('_INGESTED_TS') }} > last_run.max_ingested_ts
  {% endif %}
),

/* -------- CSV -------- */
csv as (
  select
    'CSV'                                        as src_system,
    {{ mkhash([
      "'CSV'",
      "patient::string",
      "encounter::string",
      "code::string",
      "TO_VARCHAR(" ~ to_date_safe('\"DATE\"') ~ ")"
    ]) }}                                         as src_observation_id,
    patient::string                               as src_patient_id,
    encounter::string                             as src_encounter_id,
    {{ to_date_safe('"DATE"') }}::timestamp_ntz   as effective_ts,
    {{ to_date_safe('"DATE"') }}::timestamp_ntz   as issued_ts,
    'FINAL'                                       as status,
    upper(trim(category))                         as category_code,
    'http://terminology.hl7.org/CodeSystem/observation-category' as category_system,
    {{ nullif_trim("regexp_replace(trim(regexp_replace(coalesce(category,''),'\\s+',' ')),'[[:cntrl:]]','')") }} as category_display,
    code::string                                  as code,
    null::string                                  as code_system,
    {{ nullif_trim("regexp_replace(trim(regexp_replace(coalesce(description,''),'\\s+',' ')),'[[:cntrl:]]','')") }} as code_display,
    to_varchar(value)                              as value_raw,
    regexp_substr(to_varchar(value), '{{ OP_RE }}') as value_operator,
    try_to_double(regexp_substr(to_varchar(value), '{{ NUM_RE }}')) as value_numeric,
    {{ nullif_trim('units') }}                     as value_unit,
    null::string                                   as value_code,
    null::string                                   as value_system,
    null::string                                   as value_text,
    /* align with HL7 extras */
    cast(null as string)                           as ref_range_text,
    cast(null as string)                           as abnormal_flag,
    {{ to_ts_safe('_INGESTED_TS') }}               as src__ingested_ts
  from {{ source('BRONZE_CSV','BRONZE_CSV_OBSERVATIONS') }}
  {% if is_incremental() %}
  cross join last_run
  where {{ to_ts_safe('_INGESTED_TS') }} > last_run.max_ingested_ts
  {% endif %}
),

/* -------- HL7 -------- */
hl7 as (
  select
    'HL7'                                        as src_system,
    result_id::string                            as src_observation_id,
    patient_id::string                           as src_patient_id,
    null::string                                 as src_encounter_id,
    {{ to_ts_safe('observation_ts_tz') }}        as effective_ts,
    {{ to_ts_safe('observation_ts_tz') }}        as issued_ts,
    upper(trim(result_status))                   as status,
    null::string                                 as category_code,
    null::string                                 as category_system,
    null::string                                 as category_display,
    test_code                                    as code,
    null::string                                 as code_system,
    {{ nullif_trim("regexp_replace(trim(regexp_replace(coalesce(test_text,''),'\\s+',' ')),'[[:cntrl:]]','')") }} as code_display,
    to_varchar(result_value)                      as value_raw,
    regexp_substr(to_varchar(result_value), '{{ OP_RE }}') as value_operator,
    try_to_double(regexp_substr(to_varchar(result_value), '{{ NUM_RE }}')) as value_numeric,
    {{ nullif_trim('units_text') }}               as value_unit,
    null::string                                  as value_code,
    null::string                                  as value_system,
    null::string                                  as value_text,
    /* HL7-only extras */
    {{ nullif_trim('ref_range') }}                as ref_range_text,
    {{ nullif_trim('abnormal_flag') }}            as abnormal_flag,
    {{ to_ts_safe('_INGESTED_TS') }}              as src__ingested_ts
  from {{ source('BRONZE_HL7','BRONZE_HL7_OBSERVATION') }}
  {% if is_incremental() %}
  cross join last_run
  where {{ to_ts_safe('_INGESTED_TS') }} > last_run.max_ingested_ts
  {% endif %}
),

u as (
  select * from fhir
  union all select * from csv
  union all select * from hl7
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
    {{ mkhash(["'OBS'", "src_system", "src_observation_id"]) }} as record_sk,
    *
  from joined
)

select
  record_sk,
  person_sk,
  encounter_sk,
  src_system,
  src_observation_id,
  src_patient_id,
  src_encounter_id,
  effective_ts,
  issued_ts,
  status,
  category_code, category_system, category_display,
  code, code_system, code_display,
  value_raw, value_operator, value_numeric, value_unit,
  value_code, value_system, value_text,
  ref_range_text, abnormal_flag,
  src__ingested_ts
from collapsed
{{ is_incremental_newer_ts('src__ingested_ts') }}
qualify row_number() over (
  partition by src_system, src_observation_id
  order by src__ingested_ts desc
) = 1
