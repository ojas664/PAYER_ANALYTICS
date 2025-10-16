{{ config(
  schema='SILVER_CLINICAL',
  alias='DIAGNOSTIC_REPORT',
  materialized='incremental',
  incremental_strategy='merge',
  unique_key=['record_sk'],
  on_schema_change='sync_all_columns'
) }}

with px as (
  select src_system, src_patient_id, person_sk
  from {{ ref('patient_xwalk') }}
),
/* Alias encounter_id -> src_encounter_id to match downstream join keys */
ex as (
  select
    src_system,
    encounter_id as src_encounter_id,
    encounter_sk
  from {{ ref('encounter_xwalk') }}
),

fhir as (
  select
    'FHIR'                         as src_system,
    resource_id::string            as src_report_id,
    patient_id::string             as src_patient_id,
    encounter_id::string           as src_encounter_id,

    upper(trim(status))            as status,

    category_code::string          as category_code,
    category_system::string        as category_system,
    {{ nullif_trim("regexp_replace(coalesce(category_display,''), '[[:cntrl:]]','')") }} as category_display,

    report_code::string            as report_code,
    report_code_system::string     as report_code_system,
    {{ nullif_trim("regexp_replace(coalesce(report_code_display,''), '[[:cntrl:]]','')") }} as report_code_display,
    {{ nullif_trim("regexp_replace(coalesce(report_code_text   ,''), '[[:cntrl:]]','')") }} as report_code_text,

    {{ to_ts_safe('effective_ts') }} as effective_ts,
    {{ to_ts_safe('issued_ts')    }} as issued_ts,

    performer_id::string           as performer_id,
    {{ nullif_trim("regexp_replace(coalesce(performer_display,''), '[[:cntrl:]]','')") }} as performer_display,

    try_to_number(result_count)    as result_count,
    first_result_observation_id::string as first_result_observation_id,
    {{ nullif_trim("regexp_replace(coalesce(first_result_display,''), '[[:cntrl:]]','')") }} as first_result_display,

    presented_content_type         as presented_content_type,
    presented_data_base64          as presented_data_base64,

    {{ to_ts_safe('_INGESTED_TS') }} as src__ingested_ts
  from {{ source('BRONZE_FHIR','BRONZE_FHIR_DiagnosticReport') }}
),

u as (select * from fhir),

joined as (
  select u.*, px.person_sk, ex.encounter_sk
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
    {{ mkhash(["'DRPT'", "src_system", "src_report_id"]) }} as record_sk,
    *
  from joined
)

select
  record_sk,
  person_sk,
  encounter_sk,

  src_system,
  src_report_id,
  src_patient_id,
  src_encounter_id,

  status,

  category_code, category_system, category_display,
  report_code, report_code_system, report_code_display, report_code_text,

  effective_ts, issued_ts,
  performer_id, performer_display,

  result_count,
  first_result_observation_id,
  first_result_display,

  presented_content_type,
  presented_data_base64,

  src__ingested_ts
from collapsed
{{ is_incremental_newer_ts('src__ingested_ts') }}
qualify row_number() over (
  partition by src_system, src_report_id
  order by src__ingested_ts desc
) = 1
