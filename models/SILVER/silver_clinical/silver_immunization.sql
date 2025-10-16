{{ config(
  schema='SILVER_CLINICAL',
  alias='IMMUNIZATION',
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
  -- FIX: alias ENCOUNTER_ID -> src_encounter_id to match downstream join key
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

fhir as (
  select
    'FHIR'                                             as src_system,
    nullif(trim(resource_id::string), '')              as src_imm_id,
    nullif(trim(patient_id::string), '')               as src_patient_id,
    nullif(trim(encounter_id::string), '')             as src_encounter_id,

    upper(trim(status))                                as status,
    {{ to_ts_safe('occurrence_ts') }}                  as occurrence_ts,
    nullif(trim(cvx_code::string), '')                 as vaccine_code,
    nullif(trim(cvx_system::string), '')               as vaccine_system,
    vaccine_display                                    as vaccine_display,

    -- extra useful fields from FHIR
    primary_source                                     as primary_source,
    nullif(trim(location_id), '')                      as location_id,
    nullif(trim(location_display), '')                 as location_display,

    {{ to_ts_safe('_INGESTED_TS') }}                   as src__ingested_ts
  from {{ source('BRONZE_FHIR','BRONZE_FHIR_Immunization') }}
  {% if is_incremental() %}
  cross join last_run
  where {{ to_ts_safe('_INGESTED_TS') }} > last_run.max_ingested_ts
  {% endif %}
),

csv as (
  select
    'CSV'                                             as src_system,
    {{ mkhash([
      "'CSV'",
      "patient::string",
      "encounter::string",
      "code::string",
      "TO_VARCHAR(" ~ to_date_safe('\"DATE\"') ~ ")"
    ]) }}                                             as src_imm_id,
    nullif(trim(patient::string), '')                 as src_patient_id,
    nullif(trim(encounter::string), '')               as src_encounter_id,
    'COMPLETED'                                       as status,
    {{ to_date_safe('"DATE"') }}::timestamp_ntz       as occurrence_ts,
    nullif(trim(code::string), '')                    as vaccine_code,
    /* default CVX system when code looks numeric */
    case when regexp_like(code::string, '^[0-9]+$') then 'http://hl7.org/fhir/sid/cvx' end
                                                     as vaccine_system,
    description                                       as vaccine_display,

    /* no primary_source/location in CSV */
    cast(null as boolean)                             as primary_source,
    cast(null as string)                              as location_id,
    cast(null as string)                              as location_display,

    {{ to_ts_safe('_INGESTED_TS') }}                  as src__ingested_ts
  from {{ source('BRONZE_CSV','BRONZE_CSV_IMMUNIZATIONS') }}
  {% if is_incremental() %}
  cross join last_run
  where {{ to_ts_safe('_INGESTED_TS') }} > last_run.max_ingested_ts
  {% endif %}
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
    {{ mkhash(["'IMMU'", "src_system", "src_imm_id"]) }} as record_sk,
    *
  from joined
)

select
  record_sk,
  person_sk,
  encounter_sk,
  src_system,
  src_imm_id,
  src_patient_id,
  src_encounter_id,
  status,
  occurrence_ts,
  vaccine_code, vaccine_system, vaccine_display,
  primary_source,            -- new
  location_id, location_display,  -- new
  src__ingested_ts
from collapsed
qualify row_number() over (
  partition by src_system, src_imm_id
  order by src__ingested_ts desc
) = 1
