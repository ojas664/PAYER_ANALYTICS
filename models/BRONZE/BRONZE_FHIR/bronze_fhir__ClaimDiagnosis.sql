{{ config(
  schema='BRONZE_FHIR',
  alias='BRONZE_FHIR_ClaimDiagnosis',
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
  d.value:"sequence"::int                                                     as sequence,
  d.value:"diagnosisReference":"reference"::string                            as diagnosis_reference,
  {{ fhir_ref_to_id('d.value:"diagnosisReference":"reference"::string') }}    as diagnosis_id,
  current_timestamp()                                                         as _INGESTED_TS
from src,
lateral flatten(input => r:"diagnosis") d

qualify row_number() over (
  partition by resource_id, d.value:"sequence"::int
  order by load_ts desc, src_file desc
) = 1

{% if is_incremental() %}
  and not exists (
    select 1 from {{ this }} t
     where t.claim_id = resource_id
       and t.sequence = d.value:"sequence"::int
  )
{% endif %}
