{{ config(schema='BRONZE_HL7',
    alias='BRONZE_HL7_Allergy',materialized='incremental', unique_key='allergy_id', on_schema_change='append_new_columns') }}

with src as (
  select
    raw:allergy_id::string        as allergy_id,
    raw:patient_id::string        as patient_id,
    raw:allergen_code::string     as allergen_code,
    raw:allergen_text::string     as allergen_text,
    raw:severity::string          as severity,
    raw:reaction::string          as reaction,
    {{ tz("raw:source_msg_ts::string") }} as source_msg_ts_tz,
    src_file, load_ts
  from {{ source('raw_hl7','allergy_raw') }}
),
dedup as (
  select *, row_number() over (partition by allergy_id, src_file order by load_ts desc) rn
  from src
)
select * from dedup where rn=1
