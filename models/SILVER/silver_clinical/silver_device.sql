{{ config(
  schema='SILVER_CLINICAL',
  alias='DEVICE',
  materialized='incremental',
  incremental_strategy='merge',
  unique_key=['record_sk'],
  on_schema_change='sync_all_columns'
) }}

with px as (
  select src_system, src_patient_id, person_sk
  from {{ ref('patient_xwalk') }}
),
/* Alias encounter_id -> src_encounter_id so downstream joins work */
ex as (
  select
    src_system,
    encounter_id as src_encounter_id,
    encounter_sk
  from {{ ref('encounter_xwalk') }}
),

/* -------- FHIR Device -------- */
fhir as (
  select
    'FHIR'                                        as src_system,
    resource_id::string                           as src_device_id,
    patient_id::string                            as src_patient_id,
    null::string                                  as src_encounter_id,

    upper(trim(status))                           as status,
    type_code::string                             as type_code,
    type_system                                   as type_system,
    {{ nullif_trim("regexp_replace(coalesce(type_display,''), '[[:cntrl:]]', '')") }} as type_display,
    {{ nullif_trim("regexp_replace(coalesce(type_text   ,''), '[[:cntrl:]]', '')") }} as type_text,

    {{ nullif_trim("regexp_replace(coalesce(device_name      ,''), '[[:cntrl:]]', '')") }} as device_name,
    {{ nullif_trim("regexp_replace(coalesce(device_name_type ,''), '[[:cntrl:]]', '')") }} as device_name_type,
    {{ nullif_trim("regexp_replace(coalesce(distinct_identifier,''), '[[:cntrl:]]', '')") }} as distinct_identifier,
    {{ nullif_trim("regexp_replace(coalesce(serial_number    ,''), '[[:cntrl:]]', '')") }} as serial_number,
    {{ nullif_trim("regexp_replace(coalesce(lot_number       ,''), '[[:cntrl:]]', '')") }} as lot_number,

    {{ to_ts_safe('MANUFACTURE_DT') }}            as manufacture_ts,
    {{ to_ts_safe('EXPIRATION_DT') }}             as expiration_ts,

    udi_device_identifier::string                 as udi_device_identifier,
    {{ nullif_trim("regexp_replace(coalesce(udi_carrier_hrf,''), '[[:cntrl:]]', '')") }} as udi_carrier_hrf,

    {{ to_ts_safe('_INGESTED_TS') }}              as src__ingested_ts
  from {{ source('BRONZE_FHIR','BRONZE_FHIR_Device') }}
),

/* -------- CSV Devices -------- */
csv as (
  select
    'CSV'                                         as src_system,
    {{ mkhash(["'CSV'","patient::string","encounter::string","code::string","coalesce(udi,'')"]) }} as src_device_id,
    patient::string                               as src_patient_id,
    encounter::string                             as src_encounter_id,

    null::string                                  as status,
    code::string                                  as type_code,
    null::string                                  as type_system,
    {{ nullif_trim("regexp_replace(coalesce(description,''), '[[:cntrl:]]', '')") }} as type_display,
    null::string                                  as type_text,

    null::string                                  as device_name,
    null::string                                  as device_name_type,
    null::string                                  as distinct_identifier,
    null::string                                  as serial_number,
    null::string                                  as lot_number,

    {{ to_date_safe('"START"') }}::timestamp_ntz  as manufacture_ts,
    {{ to_date_safe('"STOP"')  }}::timestamp_ntz  as expiration_ts,

    null::string                                  as udi_device_identifier,
    {{ nullif_trim("regexp_replace(coalesce(udi::string,''), '[[:cntrl:]]', '')") }} as udi_carrier_hrf,

    {{ to_ts_safe('_INGESTED_TS') }}              as src__ingested_ts
  from {{ source('BRONZE_CSV','BRONZE_CSV_DEVICES') }}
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

final as (
  select
    {{ mkhash(["'DEVC'", "src_system", "src_device_id"]) }} as record_sk,
    *
  from joined
)

select
  record_sk,
  person_sk,
  encounter_sk,
  src_system,
  src_device_id,
  src_patient_id,
  src_encounter_id,
  status,
  type_code, type_system, type_display, type_text,
  device_name, device_name_type, distinct_identifier, serial_number, lot_number,
  manufacture_ts, expiration_ts,
  udi_device_identifier, udi_carrier_hrf,
  src__ingested_ts
from final
{{ is_incremental_newer_ts('src__ingested_ts') }}
qualify row_number() over (
  partition by src_system, src_device_id
  order by src__ingested_ts desc
) = 1
