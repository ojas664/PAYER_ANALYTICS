{{ config(schema='BRONZE_HL7',
    alias='BRONZE_HL7_Guarantor',materialized='incremental', unique_key='guarantor_id', on_schema_change='append_new_columns') }}

with src as (
  select
    raw:guarantor_id::string      as guarantor_id,
    raw:patient_id::string        as patient_id,
    raw:guarantor_family::string  as guarantor_family,
    raw:guarantor_given::string   as guarantor_given,
    raw:address_line::string      as address_line,
    raw:city::string              as city,
    raw:state::string             as state,
    raw:zip::string               as zip,
    raw:country::string           as country,
    raw:phone::string             as phone,
    {{ tz("raw:source_msg_ts::string") }} as source_msg_ts_tz,
    src_file, load_ts
  from {{ source('raw_hl7','guarantor_raw') }}
),
dedup as (
  select *, row_number() over (partition by guarantor_id, src_file order by load_ts desc) rn
  from src
)
select * from dedup where rn=1
