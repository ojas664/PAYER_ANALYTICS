{{ config(
    schema='BRONZE_HL7',
    alias='BRONZE_HL7_Encounter',
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='encounter_id',
    on_schema_change='append_new_columns'
) }}

with src as (
  select
    raw:encounter_id::string          as encounter_id,
    raw:patient_id::string            as patient_id,
    raw:event_code::string            as event_code,
    raw:event_trigger::string         as event_trigger,
    raw:class_code::string            as class_code,
    raw:location_raw::string          as location_raw,
    raw:loc_point_of_care::string     as loc_point_of_care,
    raw:loc_room::string              as loc_room,
    raw:loc_bed::string               as loc_bed,
    raw:loc_facility_text::string     as loc_facility_text,
    raw:attending_provider_id::string as attending_provider_id,
    raw:attending_provider_name::string as attending_provider_name,
    {{ tz("raw:admit_ts::string") }}     as admit_ts_tz,
    {{ tz("raw:discharge_ts::string") }} as discharge_ts_tz,
    {{ tz("raw:source_msg_ts::string") }} as source_msg_ts_tz,
    src_file, load_ts
  from {{ source('raw_hl7','encounter_raw') }}
),
ranked as (
  select *,
         row_number() over (partition by encounter_id order by load_ts desc, src_file desc) rn
  from src
)
select
  encounter_id, patient_id, event_code, event_trigger, class_code,
  location_raw, loc_point_of_care, loc_room, loc_bed, loc_facility_text,
  attending_provider_id, attending_provider_name, admit_ts_tz, discharge_ts_tz,
  current_timestamp() as _INGESTED_TS
from ranked
where rn = 1
