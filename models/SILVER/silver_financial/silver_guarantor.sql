{{ config(
  schema='SILVER_FINANCIAL',
  alias='GUARANTOR',
  materialized='incremental',
  incremental_strategy='merge',
  unique_key=['record_sk'],
  on_schema_change='sync_all_columns'
) }}

with px as (
  select src_system, src_patient_id, person_sk
  from {{ ref('patient_xwalk') }}
),

hl7 as (
  select
    'HL7'                                    as src_system,
    guarantor_id::string                     as src_guarantor_id,
    patient_id::string                       as src_patient_id,

    {{ nullif_trim('guarantor_family') }}    as last_name,
    {{ nullif_trim('guarantor_given')  }}    as first_name,

    {{ nullif_trim('address_line') }}        as address_line1,
    cast(null as string)                     as address_line2,
    {{ nullif_trim('city') }}                as city,
    nullif(upper(trim(state)), '')           as state_code,
    {{ nullif_trim("regexp_replace(coalesce(zip,''),'[^0-9A-Za-z ]','')") }} as postal_code,
    {{ nullif_trim('country') }}             as country,

    {{ nullif_trim("regexp_replace(coalesce(phone,''),'\\D','')") }} as phone,

    {{ to_ts_safe('SOURCE_MSG_TS_TZ') }}     as source_msg_ts,
    src_file                                 as src_file,
    {{ to_ts_safe('LOAD_TS') }}              as src__ingested_ts,

    rn::number                               as src_row_num
  from {{ source('BRONZE_HL7','BRONZE_HL7_GUARANTOR') }}
),

joined as (
  select h.*, px.person_sk
  from hl7 h
  left join px
    on px.src_system = h.src_system
   and px.src_patient_id = h.src_patient_id
),

final as (
  select
    {{ mkhash(["'GRT'", "src_system", "src_guarantor_id"]) }} as record_sk,
    *
  from joined
)

select
  record_sk,
  person_sk,

  src_system,
  src_guarantor_id,
  src_patient_id,

  first_name,
  last_name,

  address_line1,
  address_line2,
  city,
  state_code,
  postal_code,
  country,

  phone,

  source_msg_ts,
  src_file,
  src_row_num,
  src__ingested_ts
from final
{{ is_incremental_newer_ts('src__ingested_ts') }}
qualify row_number() over (
  partition by src_system, src_guarantor_id
  order by src__ingested_ts desc, src_row_num desc
) = 1
