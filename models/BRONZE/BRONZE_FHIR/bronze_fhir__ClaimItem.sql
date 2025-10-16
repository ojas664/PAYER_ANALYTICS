{{ config(
  schema='BRONZE_FHIR',
  alias='BRONZE_FHIR_ClaimItem',
  materialized='incremental',
  unique_key=['claim_id','item_sequence'],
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
  resource_id                                                            as claim_id,
  i.value:"sequence"::int                                                as item_sequence,

  -- encounter (first ref if array present)
  i.value:"encounter"[0]:"reference"::string                             as encounter_reference,
  {{ fhir_ref_to_id('i.value:"encounter"[0]:"reference"::string') }}     as encounter_id,

  -- productOrService
  i.value:"productOrService":"coding"[0]:"code"::string                   as product_code,
  i.value:"productOrService":"coding"[0]:"display"::string                as product_display,
  i.value:"productOrService":"coding"[0]:"system"::string                 as product_system,
  i.value:"productOrService":"text"::string                               as product_text,

  -- sequences on the item (store firsts; arrays also retained as VARIANT if you want to use them downstream)
  i.value:"diagnosisSequence"[0]::int                                     as diagnosis_sequence_first,
  i.value:"informationSequence"[0]::int                                   as information_sequence_first,
  i.value:"procedureSequence"[0]::int                                     as procedure_sequence_first,

  -- money
  i.value:"net":"currency"::string                                        as net_currency,
  i.value:"net":"value"::float                                            as net_value,

  current_timestamp()                                                     as _INGESTED_TS
from src,
lateral flatten(input => r:"item") i

qualify row_number() over (
  partition by resource_id, i.value:"sequence"::int
  order by load_ts desc, src_file desc
) = 1

{% if is_incremental() %}
  and not exists (
    select 1 from {{ this }} t
     where t.claim_id = resource_id
       and t.item_sequence = i.value:"sequence"::int
  )
{% endif %}
