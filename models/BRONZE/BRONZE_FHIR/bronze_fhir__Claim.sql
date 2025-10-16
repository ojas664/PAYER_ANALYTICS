{{ config(
  schema='BRONZE_FHIR',
  alias='BRONZE_FHIR_Claim',
  materialized='incremental',
  unique_key='claim_id',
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
),

/* Contained Coverage: resolve "#coverage" and expose payor name (if present) */
cov_contained as (
  select
    s.resource_id,
    c.value:"id"::string                  as cov_local_id,
    c.value:"payor"[0]:"display"::string  as cov_payor_display
  from src s,
       lateral flatten(input => s.r:"contained") c
  where c.value:"resourceType"::string = 'Coverage'
),

/* Normalize insurance[0].coverage.reference into an ID */
norm as (
  select
    s.*,
    s.r:"insurance"[0]:"coverage":"reference"::string as cov_ref_raw,
    case
      when s.r:"insurance"[0]:"coverage":"reference"::string like '#%' then
        regexp_replace(s.r:"insurance"[0]:"coverage":"reference"::string, '^#', '')
      when s.r:"insurance"[0]:"coverage":"reference"::string ilike 'coverage/%' then
        split_part(s.r:"insurance"[0]:"coverage":"reference"::string, '/', 2)
      when s.r:"insurance"[0]:"coverage":"reference"::string ilike 'urn:uuid:%' then
        regexp_substr(s.r:"insurance"[0]:"coverage":"reference"::string, '[^:]+$')
      else
        {{ fhir_ref_to_id('s.r:"insurance"[0]:"coverage":"reference"::string') }}
    end as cov_id_norm,

    -- payer display directly from Claim (no scalar subqueries)
    nullif(trim(s.r:"insurance"[0]:"coverage":"display"::string), '') as payer_display_claim
  from src s
),

/* Payer SK lookup (from your FHIR_PAYER_SK model) */
payer as (
  select PAYER_SK, NAME_U
  from {{ ref('PAYER_ID_MAP_AUTO_FHIR') }}
)

select
  -- keys
  n.resource_id                                                     as claim_id,

  -- patient
  {{ fhir_ref_to_id('n.r:"patient":"reference"::string') }}         as patient_id,
  n.r:"patient":"display"::string                                   as patient_display,
  n.r:"patient":"reference"::string                                 as patient_reference,

  -- status / use / type
  n.r:"status"::string                                              as status,
  n.r:"use"::string                                                 as claim_use,
  n.r:"type":"coding"[0]:"code"::string                             as type_code,
  n.r:"type":"coding"[0]:"system"::string                           as type_system,

  -- billable window & created
  try_to_timestamp_ntz(n.r:"created"::string)                       as created_ts,
  try_to_timestamp_ntz(n.r:"billablePeriod":"start"::string)        as billable_start_ts,
  try_to_timestamp_ntz(n.r:"billablePeriod":"end"::string)          as billable_end_ts,

  -- provider / facility
  n.r:"provider":"display"::string                                  as provider_display,
  {{ fhir_ref_to_id('n.r:"provider":"reference"::string') }}        as provider_id,
  n.r:"facility":"display"::string                                  as facility_display,
  {{ fhir_ref_to_id('n.r:"facility":"reference"::string') }}        as facility_id,

  -- priority
  n.r:"priority":"coding"[0]:"code"::string                         as priority_code,
  n.r:"priority":"coding"[0]:"system"::string                       as priority_system,

  -- prescription
  n.r:"prescription":"reference"::string                            as prescription_reference,
  {{ fhir_ref_to_id('n.r:"prescription":"reference"::string') }}    as prescription_id,

  -- totals
  n.r:"total":"currency"::string                                    as total_currency,
  n.r:"total":"value"::float                                        as total_value,

  -- insurance[0] (first)
  n.r:"insurance"[0]:"sequence"::int                                as insurance_0_sequence,
  n.r:"insurance"[0]:"focal"::boolean                               as insurance_0_focal,
  n.r:"insurance"[0]:"coverage":"display"::string                   as insurance_0_coverage_display,

  /* Coverage ID or fallback to payer SK */
  coalesce(
    n.cov_id_norm,
    py.PAYER_SK
  )                                                                 as insurance_0_coverage_id,

  /* optional: payer name from contained Coverage.payor.display (if present and cov_id_norm matched a contained Coverage) */
  cc.cov_payor_display                                              as insurance_0_payer_display,

  -- counts
  array_size(n.r:"diagnosis")::int                                  as diagnosis_count,
  array_size(n.r:"procedure")::int                                  as procedure_count,
  array_size(n.r:"item")::int                                       as item_count,
  array_size(n.r:"supportingInfo")::int                             as supporting_info_count,

  -- audit
  current_timestamp()                                               as _INGESTED_TS
from norm n
left join cov_contained cc
  on cc.resource_id = n.resource_id
 and cc.cov_local_id = n.cov_id_norm
left join payer py
  on py.NAME_U = upper(trim(n.payer_display_claim))

qualify row_number() over (
  partition by n.resource_id
  order by n.load_ts desc, n.src_file desc
) = 1

{% if is_incremental() %}
  and n.resource_id not in (select claim_id from {{ this }})
{% endif %}
