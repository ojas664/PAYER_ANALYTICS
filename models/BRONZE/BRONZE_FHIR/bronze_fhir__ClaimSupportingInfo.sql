{{ config(
  schema='BRONZE_FHIR',
  alias='BRONZE_FHIR_ClaimSupportingInfo',
  materialized='incremental',
  unique_key=['claim_id','sequence'],
  incremental_strategy='merge',
  on_schema_change='append_new_columns'
) }}

with src as (
  select
    resource_id,
    raw_resource:"resource" as r,
    load_ts,
    src_file
  from {{ ref('fhir_raw_entry') }}
  where resource_type = 'Claim'
)

select
  resource_id                                                       as claim_id,
  s.value:"sequence"::int                                           as sequence,

  -- category (coding[0])
  s.value:"category":"coding"[0]:"code"::string                     as category_code,
  s.value:"category":"coding"[0]:"system"::string                   as category_system,

  -- valueReference (if present)
  s.value:"valueReference":"reference"::string                      as value_reference,
  {{ fhir_ref_to_id('s.value:"valueReference":"reference"::string') }} as value_reference_id,

  current_timestamp()                                               as _INGESTED_TS
from src,
lateral flatten(input => r:"supportingInfo") s

qualify row_number() over (
  partition by resource_id, s.value:"sequence"::int
  order by load_ts desc, src_file desc
) = 1

{% if is_incremental() %}
  and not exists (
    select 1 from {{ this }} t
     where t.claim_id = resource_id
       and t.sequence = s.value:"sequence"::int
  )
{% endif %}
