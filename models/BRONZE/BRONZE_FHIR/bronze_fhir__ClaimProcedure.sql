{{ config(
  schema='BRONZE_FHIR',
  alias='BRONZE_FHIR_ClaimProcedure',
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
  resource_id                                                                 as claim_id,
  p.value:"sequence"::int                                                     as sequence,
  p.value:"procedureReference":"reference"::string                            as procedure_reference,
  {{ fhir_ref_to_id('p.value:"procedureReference":"reference"::string') }}    as procedure_id,
  current_timestamp()                                                         as _INGESTED_TS
from src,
lateral flatten(input => r:"procedure") p

qualify row_number() over (
  partition by resource_id, p.value:"sequence"::int
  order by load_ts desc, src_file desc
) = 1

{% if is_incremental() %}
  and not exists (
    select 1 from {{ this }} t
     where t.claim_id = resource_id
       and t.sequence = p.value:"sequence"::int
  )
{% endif %}
