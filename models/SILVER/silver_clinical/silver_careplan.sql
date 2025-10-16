{{ config(
  schema='SILVER_CLINICAL',
  alias='CAREPLAN',
  materialized='incremental',
  incremental_strategy='merge',
  unique_key=['record_sk'],
  on_schema_change='sync_all_columns'
) }}

with px as (
  select src_system, src_patient_id, person_sk
  from {{ ref('patient_xwalk') }}
),

-- encounter_xwalk exposes ENCOUNTER_ID; alias it for join
ex as (
  select
    src_system,
    encounter_id as src_encounter_id,
    encounter_sk
  from {{ ref('encounter_xwalk') }}
),

/* -------- FHIR CarePlan -------- */
fhir_base as (
  select
    'FHIR'                       as src_system,
    id::string                   as src_careplan_id,
    patient::string              as src_patient_id,
    encounter::string            as src_encounter_id,

    code::string                 as code,
    {{ nullif_trim("regexp_replace(trim(regexp_replace(coalesce(description,''),'\\s+',' ')),'[[:cntrl:]]','')") }} as description,
    reasoncode::string           as reason_code,
    {{ nullif_trim("regexp_replace(trim(regexp_replace(coalesce(reasondescription,''),'\\s+',' ')),'[[:cntrl:]]','')") }} as reason_description,

    "START"                      as start_raw,
    "STOP"                       as stop_raw,

    {{ to_ts_safe('_INGESTED_TS') }} as src__ingested_ts
  from {{ source('BRONZE_FHIR','BRONZE_FHIR_CarePlan') }}
),

fhir as (
  select
    src_system,
    src_careplan_id,
    src_patient_id,
    src_encounter_id,
    code, description, reason_code, reason_description,

    case
      when regexp_like(to_varchar(start_raw), '^\\d{2}-\\d{2}-\\d{4}$')
        then to_timestamp_ntz(to_varchar(start_raw), 'DD-MM-YYYY')
      else {{ to_ts_safe('start_raw') }}
    end as start_ts,
    case
      when regexp_like(to_varchar(stop_raw), '^\\d{2}-\\d{2}-\\d{4}$')
        then to_timestamp_ntz(to_varchar(stop_raw), 'DD-MM-YYYY')
      else {{ to_ts_safe('stop_raw') }}
    end as end_ts,

    src__ingested_ts
  from fhir_base
),

/* -------- CSV CarePlans -------- */
csv_base as (
  select
    'CSV'                        as src_system,
    id::string                   as src_careplan_id,
    patient::string              as src_patient_id,
    encounter::string            as src_encounter_id,

    code::string                 as code,
    {{ nullif_trim("regexp_replace(trim(regexp_replace(coalesce(description,''),'\\s+',' ')),'[[:cntrl:]]','')") }} as description,
    reasoncode::string           as reason_code,
    {{ nullif_trim("regexp_replace(trim(regexp_replace(coalesce(reasondescription,''),'\\s+',' ')),'[[:cntrl:]]','')") }} as reason_description,

    "START"                      as start_raw,
    "STOP"                       as stop_raw,

    {{ to_ts_safe('_INGESTED_TS') }} as src__ingested_ts
  from {{ source('BRONZE_CSV','BRONZE_CSV_CAREPLANS') }}
),

csv as (
  select
    src_system,
    src_careplan_id,
    src_patient_id,
    src_encounter_id,
    code, description, reason_code, reason_description,

    case
      when regexp_like(to_varchar(start_raw), '^\\d{2}-\\d{2}-\\d{4}$')
        then to_timestamp_ntz(to_varchar(start_raw), 'DD-MM-YYYY')
      else {{ to_ts_safe('start_raw') }}
    end as start_ts,
    case
      when regexp_like(to_varchar(stop_raw), '^\\d{2}-\\d{2}-\\d{4}$')
        then to_timestamp_ntz(to_varchar(stop_raw), 'DD-MM-YYYY')
      else {{ to_ts_safe('stop_raw') }}
    end as end_ts,

    src__ingested_ts
  from csv_base
),

/* -------- UNION -------- */
u as (
  select * from fhir
  union all
  select * from csv
),

/* -------- Attach person & encounter keys -------- */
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
    on ex.src_system        = u.src_system
   and ex.src_encounter_id  = u.src_encounter_id
),

/* -------- Deterministic record key -------- */
collapsed as (
  select
    {{ mkhash(["'CPLN'", "src_system", "src_careplan_id"]) }} as record_sk,
    *
  from joined
),

/* -------- Optional QA helpers (no grain change) -------- */
final as (
  select
    record_sk,
    person_sk,
    encounter_sk,
    src_system,
    src_careplan_id,
    src_patient_id,
    src_encounter_id,
    code,
    description,
    reason_code,
    reason_description,

    start_ts,
    end_ts,

    cast(start_ts as date) as start_date,
    cast(end_ts   as date) as end_date,
    case
      when end_ts is null then 'Open'
      when end_ts >= start_ts then 'Closed'
      else 'BadRange'
    end as careplan_status,
    case
      when end_ts is not null and end_ts >= start_ts
        then datediff('minute', start_ts, end_ts)
      else null
    end as duration_minutes,
    case when end_ts is not null and end_ts < start_ts then true else false end as bad_date_order,

    src__ingested_ts
  from collapsed
)

select *
from final
{{ is_incremental_newer_ts('src__ingested_ts') }}
qualify row_number() over (
  partition by src_system, src_careplan_id
  order by src__ingested_ts desc
) = 1
