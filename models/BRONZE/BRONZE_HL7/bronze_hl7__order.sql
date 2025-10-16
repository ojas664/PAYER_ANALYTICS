{{ config(
    schema='BRONZE_HL7',
    alias='BRONZE_HL7_Order',
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='order_id',
    on_schema_change='append_new_columns'
) }}

with src as (
  select
    raw:order_id::string               as order_id,
    raw:patient_id::string             as patient_id,
    raw:encounter_id::string           as encounter_id,
    raw:order_control::string          as order_control,
    raw:order_status::string           as order_status,
    raw:ordering_provider_id::string   as ordering_provider_id,
    raw:ordering_provider_name::string as ordering_provider_name,
    {{ tz("raw:order_ts::string") }}   as order_ts_tz,
    raw:svc_code::string               as svc_code,
    raw:svc_text::string               as svc_text,
    raw:priority_code::string          as priority_code,
    raw:priority::string               as priority,
    {{ tz("raw:source_msg_ts::string") }} as source_msg_ts_tz,
    src_file, load_ts
  from {{ source('raw_hl7','order_raw') }}
),
ranked as (
  select *,
         row_number() over (partition by order_id order by load_ts desc, src_file desc) rn
  from src
)
select
  order_id, patient_id, encounter_id, order_control, order_status,
  ordering_provider_id, ordering_provider_name, order_ts_tz,
  svc_code, svc_text, priority_code, priority,
  current_timestamp() as _INGESTED_TS
from ranked
where rn = 1
