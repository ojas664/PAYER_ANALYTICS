{{ config(schema='BRONZE_HL7',
    alias='BRONZE_HL7_Provider',materialized='incremental', unique_key='provider_id', on_schema_change='append_new_columns') }}

with src as (
  select
    raw:provider_id::string     as provider_id,
    raw:provider_family::string as provider_family,
    raw:provider_given::string  as provider_given,
    raw:provider_name::string   as provider_name,
    raw:role::string            as role,
    {{ tz("raw:source_msg_ts::string") }} as source_msg_ts_tz,
    src_file, load_ts
  from {{ source('raw_hl7','provider_raw') }}
),
dedup as (
  select *, row_number() over (partition by provider_id, src_file order by load_ts desc) rn
  from src
)
select * from dedup where rn=1
