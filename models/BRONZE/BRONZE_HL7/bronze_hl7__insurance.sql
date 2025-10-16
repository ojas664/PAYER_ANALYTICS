{{ config(
    schema='BRONZE_HL7',
    alias='BRONZE_HL7_Insurance',
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='insurance_id',
    on_schema_change='append_new_columns'
) }}

with src as (
  select
    raw:insurance_id::string  as insurance_id,
    raw:patient_id::string    as patient_id,
    raw:encounter_id::string  as encounter_id,
    raw:set_id::string        as set_id,
    raw:plan_id::string       as plan_id,
    raw:payer_name::string    as payer_name,
    raw:address_line::string  as address_line,
    raw:city::string          as city,
    raw:state::string         as state,
    raw:zip::string           as zip,
    raw:country::string       as country,
    {{ tz("raw:source_msg_ts::string") }} as source_msg_ts_tz,
    src_file, load_ts
  from {{ source('raw_hl7','insurance_raw') }}
),
ranked as (
  select *,
         row_number() over (partition by insurance_id order by load_ts desc, src_file desc) rn
  from src
)
select
  insurance_id, patient_id, encounter_id, set_id, plan_id, payer_name,
  address_line, city, state, zip, country,
  current_timestamp() as _INGESTED_TS
from ranked
where rn = 1
