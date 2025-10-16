{{ config(
    schema='BRONZE_HL7',
    alias='BRONZE_HL7_Observation',
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='result_id',
    on_schema_change='append_new_columns'
) }}

with src as (
  select
    raw:result_id::string          as result_id,
    raw:order_id::string           as order_id,
    raw:patient_id::string         as patient_id,
    raw:test_code::string          as test_code,
    raw:test_text::string          as test_text,
    raw:value_type::string         as value_type,
    raw:result_value::string       as result_value_raw,   -- keep raw text
    raw:units_code::string         as units_code,
    raw:units_text::string         as units_text,
    raw:ref_range::string          as ref_range,
    raw:abnormal_flag::string      as abnormal_flag,
    raw:result_status::string      as result_status,
    {{ tz("raw:observation_ts::string") }} as observation_ts_tz,
    {{ tz("raw:source_msg_ts::string") }}  as source_msg_ts_tz,
    raw:value_type_norm::string    as value_type_norm,
    raw:result_comparator::string  as result_comparator_raw,
    raw:result_value_num           as result_value_num_variant, -- could be number or string
    raw:units_norm::string         as units_norm,
    src_file, load_ts
  from {{ source('raw_hl7','observation_raw') }}
),

-- Normalize comparator and numeric value from the raw text when present
normalized as (
  select
    *,
    -- Extract first comparator if present at the start of the string
    coalesce(
      result_comparator_raw,
      iff(regexp_like(result_value_raw, '^\s*[<>=]'),
          regexp_substr(result_value_raw, '[<>=]'), null)
    ) as result_comparator_norm,

    -- Prefer explicit numeric field (cast via string), else parse from the raw text
    coalesce(
      try_to_double(result_value_num_variant::string),
      try_to_double(regexp_substr(result_value_raw, '[-+]?[0-9]*\.?[0-9]+([eE][-+]?[0-9]+)?'))
    ) as result_value_num_norm
  from src
),

ranked as (
  select *,
         row_number() over (partition by result_id order by load_ts desc, src_file desc) rn
  from normalized
)

select
  result_id,
  order_id,
  patient_id,
  test_code,
  test_text,
  value_type,
  -- keep the original text (e.g., "<0.03") for audit
  result_value_raw         as result_value,
  units_code,
  units_text,
  ref_range,
  abnormal_flag,
  result_status,
  observation_ts_tz,
  -- normalized numeric & comparator
  value_type_norm,
  result_comparator_norm   as result_comparator,
  result_value_num_norm    as result_value_num,
  units_norm,
  current_timestamp()      as _INGESTED_TS
from ranked
qualify rn = 1

{% if is_incremental() %}
  and result_id not in (select result_id from {{ this }})
{% endif %}
