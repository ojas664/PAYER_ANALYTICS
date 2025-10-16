{{ config(
    schema='BRONZE_HL7',
    alias='BRONZE_HL7_Patient',
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='patient_id',
    on_schema_change='append_new_columns'
) }}

with src as (
  select
    raw:patient_id::string   as patient_id,
    raw:name_family::string  as name_family,
    raw:name_given::string   as name_given,
    {{ tz("raw:dob::string") }} as dob_tz,     -- your tz() macro
    raw:sex::string          as sex,
    raw:race_code::string    as race_code,
    raw:race_display::string as race_display,
    raw:address_line::string as address_line,
    raw:city::string         as city,
    raw:state::string        as state,
    raw:zip::string          as zip,
    raw:country::string      as country,
    raw:phone::string        as phone,
    raw:ssn::string          as ssn,
    -- include these for dedupe ordering
    SRC_FILE,
    LOAD_TS
  from {{ source('raw_hl7','patient_raw') }}
),

ranked as (
  select
    *,
    row_number() over (
      partition by patient_id
      order by load_ts desc, src_file desc
    ) as rn
  from src
)

select
  patient_id, name_family, name_given, dob_tz, sex, race_code, race_display,
  address_line, city, state, zip, country, phone, ssn,
  current_timestamp() as _INGESTED_TS
from ranked
qualify rn = 1

{% if is_incremental() %}
  and patient_id not in (select patient_id from {{ this }})
{% endif %}
