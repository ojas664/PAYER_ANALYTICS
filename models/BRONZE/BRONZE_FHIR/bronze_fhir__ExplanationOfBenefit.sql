{{ config(
  schema='BRONZE_FHIR',
  alias='BRONZE_FHIR_ExplanationOfBenefit',
  materialized='incremental',
  unique_key='ROW_ID',
  incremental_strategy='merge',
  on_schema_change='append_new_columns'
) }}

-- 0) Base
with base as (
  select
    resource_id,
    raw_resource:"resource" as r
  from {{ ref('fhir_raw_entry') }}
  where resource_type = 'ExplanationOfBenefit'
),

-- 1) Contained Coverage (for "#coverage" fragments)
coverage_contained as (
  select
    b.resource_id,
    cv.value:"id"::string                  as cov_local_id,
    cv.value:"status"::string              as cov_status,
    cv.value:"type":"text"::string         as cov_type_text,
    cv.value:"payor"[0]:"display"::string  as cov_payor_display
  from base b,
       lateral flatten(input => b.r:"contained") cv
  where cv.value:"resourceType"::string = 'Coverage'
),

-- 2) Header-level fields
header as (
  select
    b.resource_id,

    {{ fhir_ref_to_id('b.r:"patient":"reference"::string') }} as patient_id,

    try_to_timestamp_ntz(b.r:"created"::string)                                           as created_ts,
    try_to_timestamp_ntz(b.r:"billablePeriod":"start"::string)                            as billable_start,
    try_to_timestamp_ntz(b.r:"billablePeriod":"end"::string)                              as billable_end,

    b.r:"type":"coding"[0]:"code"::string                                                 as claim_type_code,
    b.r:"type":"coding"[0]:"display"::string                                              as claim_type_display,
    b.r:"type":"coding"[0]:"system"::string                                               as claim_type_system,

    b.r:"status"::string                                                                  as status,
    b.r:"outcome"::string                                                                 as outcome,

    b.r:"identifier"[0]:"system"::string                                                  as id_primary_system,
    b.r:"identifier"[0]:"value"::string                                                   as id_primary_value,

    {{ fhir_ref_to_id('b.r:"claim":"reference"::string') }}                               as claim_id,

    {{ fhir_ref_to_id('b.r:"insurance"[0]:"coverage":"reference"::string') }}             as coverage_id,
    b.r:"insurance"[0]:"coverage":"display"::string                                       as coverage_display,
    b.r:"insurance"[0]:"focal"::boolean                                                   as insurance_focal,

    b.r:"insurer":"display"::string                                                       as insurer_display,
    {{ fhir_ref_to_id('b.r:"insurer":"reference"::string') }}                             as insurer_id,

    b.r:"facility":"display"::string                                                      as facility_display,
    {{ fhir_ref_to_id('b.r:"facility":"reference"::string') }}                            as facility_id,

    {{ fhir_ref_to_id('b.r:"careTeam"[0]:"provider":"reference"::string') }}              as careteam_provider_id,
    b.r:"careTeam"[0]:"role":"coding"[0]:"code"::string                                   as careteam_role_code,
    b.r:"careTeam"[0]:"role":"coding"[0]:"display"::string                                as careteam_role_display,
    b.r:"careTeam"[0]:"role":"coding"[0]:"system"::string                                 as careteam_role_system,

    {{ fhir_ref_to_id('b.r:"diagnosis"[0]:"diagnosisReference":"reference"::string') }}   as dx1_condition_id,
    {{ fhir_ref_to_id('b.r:"diagnosis"[1]:"diagnosisReference":"reference"::string') }}   as dx2_condition_id,

    -- join contained Coverage by fragment id (strip '#')
    cc.cov_status,
    cc.cov_type_text,
    cc.cov_payor_display,

    b.r as r
  from base b
  left join coverage_contained cc
    on cc.resource_id = b.resource_id
   and cc.cov_local_id = regexp_replace(b.r:"insurance"[0]:"coverage":"reference"::string, '^#', '')
),

-- 3) One row per item
items as (
  select
    h.*,
    it.value                                   as item_v,
    try_to_number(it.value:"sequence"::string) as item_sequence
  from header h
  left join lateral flatten(input => h.r:"item") it
),

-- 4) Core item fields  (PASS THROUGH coverage_display & cov_payor_display!)
item_core as (
  select
    i.resource_id,
    i.patient_id,
    i.created_ts,
    i.billable_start,
    i.billable_end,

    i.claim_type_code, i.claim_type_display, i.claim_type_system,
    i.status, i.outcome,

    i.id_primary_system, i.id_primary_value,
    i.claim_id, i.coverage_id, i.insurance_focal,

    i.insurer_display, i.insurer_id,
    i.coverage_display,
    i.cov_payor_display,
    i.facility_display, i.facility_id,

    i.careteam_provider_id, i.careteam_role_code, i.careteam_role_display, i.careteam_role_system,
    i.dx1_condition_id, i.dx2_condition_id,

    i.item_sequence,

    {{ fhir_ref_to_id('i.item_v:"encounter"[0]:"reference"::string') }} as item_encounter_id,

    i.item_v:"category":"coding"[0]:"code"::string    as item_category_code,
    i.item_v:"category":"coding"[0]:"display"::string as item_category_display,
    i.item_v:"category":"coding"[0]:"system"::string  as item_category_system,

    i.item_v:"productOrService":"coding"[0]:"code"::string    as product_or_service_code,
    i.item_v:"productOrService":"coding"[0]:"display"::string as product_or_service_display,
    i.item_v:"productOrService":"coding"[0]:"system"::string  as product_or_service_system,
    i.item_v:"productOrService":"text"::string                as product_or_service_text,

    i.item_v:"locationCodeableConcept":"coding"[0]:"code"::string    as location_code,
    i.item_v:"locationCodeableConcept":"coding"[0]:"display"::string as location_display,
    i.item_v:"locationCodeableConcept":"coding"[0]:"system"::string  as location_system,

    try_to_timestamp_ntz(i.item_v:"servicedPeriod":"start"::string)   as service_start,
    try_to_timestamp_ntz(i.item_v:"servicedPeriod":"end"::string)     as service_end,

    try_to_number(i.item_v:"net":"value"::string)  as net_value,
    i.item_v:"net":"currency"::string              as net_currency,

    i.item_v
  from items i
),

-- 5) Adjudication pivot (includes copay & denied)
adjud as (
  select
    ic.resource_id,
    ic.item_sequence,
    aj.value:"category":"coding"[0]:"code"::string    as adj_code,
    try_to_number(aj.value:"amount":"value"::string)  as adj_amount
  from item_core ic,
       lateral flatten(input => ic.item_v:"adjudication") aj
),

adjud_pivot as (
  select
    resource_id,
    item_sequence,

    max(case
          when lower(adj_code) in ('allowed','eligible','benefit') then adj_amount
          when adj_code ilike '%line_alowd_chrg_amt%' then adj_amount
          when adj_code ilike '%line_alowd_amt%'      then adj_amount
        end) as amount_allowed,

    max(case
          when lower(adj_code) in ('paid','benefitpaid','payment') then adj_amount
          when adj_code ilike '%line_prvdr_pmt_amt%' then adj_amount
        end) as amount_paid,

    max(case
          when lower(adj_code) = 'copay' then adj_amount
          when adj_code ilike '%copay%' or adj_code ilike '%co_pay%' then adj_amount
        end) as amount_copay,

    max(case
          when lower(adj_code) = 'coinsurance' then adj_amount
          when adj_code ilike '%line_coinsrnc_amt%' then adj_amount
        end) as amount_coinsurance,

    max(case
          when lower(adj_code) = 'deductible' then adj_amount
          when adj_code ilike '%line_bene_ptb_ddctbl_amt%' then adj_amount
          when adj_code ilike '%ptb_ddctbl%' or adj_code ilike '%ddctbl%' then adj_amount
        end) as amount_deductible,

    max(case
          when lower(adj_code) in ('denial','denied','noncovered') then adj_amount
          when adj_code ilike '%denial%' or adj_code ilike '%noncovered%' then adj_amount
        end) as amount_denied

  from adjud
  group by resource_id, item_sequence
),

-- 6) Payer SK lookup
payer as (
  select PAYER_SK, NAME_U from {{ ref('PAYER_ID_MAP_AUTO_FHIR') }}
),

-- 7) Final output (existing columns + PAYER_ID)
final as (
  select
    {{ mkhash([
      "ic.resource_id",
      "coalesce(to_varchar(ic.item_sequence),'')",
      "coalesce(ic.patient_id,'')",
      "coalesce(ic.product_or_service_code,'')",
      "coalesce(to_varchar(ic.service_start),'')",
      "coalesce(to_varchar(ic.service_end),'')"
    ]) }} as ROW_ID,

    ic.resource_id as RESOURCE_ID,
    ic.patient_id  as PATIENT_ID,
    ic.claim_id    as CLAIM_ID,
    ic.coverage_id as COVERAGE_ID,
    ic.insurer_id  as INSURER_ID,
    ic.facility_id as FACILITY_ID,
    ic.item_encounter_id as ITEM_ENCOUNTER_ID,

    ic.created_ts as CREATED_TS,
    ic.billable_start as BILLABLE_START,
    ic.billable_end as BILLABLE_END,
    ic.service_start as SERVICE_START,
    ic.service_end as SERVICE_END,

    ic.claim_type_code as CLAIM_TYPE_CODE,
    ic.claim_type_display as CLAIM_TYPE_DISPLAY,
    ic.claim_type_system as CLAIM_TYPE_SYSTEM,
    ic.status as STATUS,
    ic.outcome as OUTCOME,

    -- payer display assembled from available sources
    coalesce(
      nullif(trim(ic.insurer_display), ''),
      nullif(trim(ic.coverage_display), ''),
      nullif(trim(ic.cov_payor_display), '')
    ) as PAYER_DISPLAY,

    -- NEW: payer SK
    py.PAYER_SK as PAYER_ID,

    ic.id_primary_system as ID_PRIMARY_SYSTEM,
    ic.id_primary_value  as ID_PRIMARY_VALUE,

    ic.careteam_provider_id as CARETEAM_PROVIDER_ID,
    ic.careteam_role_code   as CARETEAM_ROLE_CODE,
    ic.careteam_role_display as CARETEAM_ROLE_DISPLAY,
    ic.careteam_role_system as CARETEAM_ROLE_SYSTEM,
    ic.dx1_condition_id as DX1_CONDITION_ID,
    ic.dx2_condition_id as DX2_CONDITION_ID,

    ic.item_sequence as ITEM_SEQUENCE,
    ic.item_category_code as ITEM_CATEGORY_CODE,
    ic.item_category_display as ITEM_CATEGORY_DISPLAY,
    ic.item_category_system as ITEM_CATEGORY_SYSTEM,

    ic.product_or_service_code as PRODUCT_OR_SERVICE_CODE,
    ic.product_or_service_display as PRODUCT_OR_SERVICE_DISPLAY,
    ic.product_or_service_system as PRODUCT_OR_SERVICE_SYSTEM,
    ic.product_or_service_text as PRODUCT_OR_SERVICE_TEXT,

    ic.location_code as LOCATION_CODE,
    ic.location_display as LOCATION_DISPLAY,
    ic.location_system as LOCATION_SYSTEM,

    ic.net_value as NET_VALUE,
    ic.net_currency as NET_CURRENCY,

    coalesce(ap.amount_allowed,0)      as AMOUNT_ALLOWED,
    coalesce(ap.amount_paid,0)         as AMOUNT_PAID,
    coalesce(ap.amount_copay,0)        as AMOUNT_COPAY,
    coalesce(ap.amount_coinsurance,0)  as AMOUNT_COINSURANCE,
    coalesce(ap.amount_deductible,0)   as AMOUNT_DEDUCTIBLE,
    coalesce(ap.amount_denied,0)       as AMOUNT_DENIED,

    current_timestamp()::timestamp_ntz as _INGESTED_TS
  from item_core ic
  left join adjud_pivot ap
    on ap.resource_id = ic.resource_id
   and ap.item_sequence = ic.item_sequence
  left join payer py
    on py.NAME_U = upper(trim(coalesce(
      nullif(trim(ic.insurer_display), ''),
      nullif(trim(ic.coverage_display), ''),
      nullif(trim(ic.cov_payor_display), '')
    )))
)

select *
from final
{% if is_incremental() %}
where ROW_ID not in (select ROW_ID from {{ this }})
{% endif %}
