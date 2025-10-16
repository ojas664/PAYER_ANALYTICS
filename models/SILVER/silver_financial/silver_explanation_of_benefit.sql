{{ config(
  schema='SILVER_FINANCIAL',
  alias='EXPLANATION_OF_BENEFIT',
  materialized='incremental',
  incremental_strategy='merge',
  unique_key=['record_sk'],
  on_schema_change='sync_all_columns'
) }}

with
/* ---------------- Keys & Xwalks ---------------- */
px as (
  select src_system, src_patient_id, person_sk
  from {{ ref('patient_xwalk') }}
),
ex as (
  select src_system, encounter_id as src_encounter_id, encounter_sk
  from {{ ref('encounter_xwalk') }}
),
cx as (
  select src_system, src_claim_id, claim_sk
  from {{ ref('claim_xwalk') }}
),
pxw as (
  select
    src_system,
    payer_id   as src_payer_id,
    payer_sk   as payer_sk_norm,
    payer_name as payer_name_norm
  from {{ ref('payer_xwalk') }}
),

/* ---------------- Get last ingested once (avoids correlated aggregate) ---------------- */
{% if is_incremental() %}
last_run as (
  select coalesce(max(src__ingested_ts), to_timestamp_ntz('1900-01-01')) as max_ingested_ts
  from {{ this }}
),
{% endif %}

/* ---------------- FHIR EOB ---------------- */
fhir as (
  select
    'FHIR'                                   as src_system,
    resource_id::string                      as src_eob_id,

    patient_id::string                       as src_patient_id,
    claim_id::string                         as src_claim_id,

    coverage_id::string                      as coverage_id,
    insurer_id::string                       as insurer_id,
    facility_id::string                      as facility_id,
    item_encounter_id::string                as src_encounter_id,

    {{ to_ts_safe('created_ts') }}           as created_ts,
    {{ to_ts_safe('billable_start') }}       as billable_start_ts,
    {{ to_ts_safe('billable_end') }}         as billable_end_ts,
    {{ to_ts_safe('service_start') }}        as service_start_ts,
    {{ to_ts_safe('service_end') }}          as service_end_ts,

    claim_type_code                          as claim_type_code,
    claim_type_display                       as claim_type_display,
    claim_type_system                        as claim_type_system,

    case
      when lower(coalesce(claim_type_code,   '')) in ('1','professional','prof') then 'PROFESSIONAL'
      when lower(coalesce(claim_type_display,'')) in ('professional','prof')     then 'PROFESSIONAL'
      when lower(coalesce(claim_type_code,   '')) in ('2','institutional','inst') then 'INSTITUTIONAL'
      when lower(coalesce(claim_type_display,'')) in ('institutional','inst')     then 'INSTITUTIONAL'
      when lower(coalesce(claim_type_code,   '')) in ('pharmacy','rx')            then 'PHARMACY'
      when lower(coalesce(claim_type_display,'')) in ('pharmacy','rx')            then 'PHARMACY'
      else null
    end                                       as claim_type_norm,

    status                                   as status,
    outcome                                  as outcome,

    payer_display                            as payer_display,
    payer_id::string                         as payer_id,

    id_primary_system                        as id_primary_system,
    id_primary_value                         as id_primary_value,

    careteam_provider_id::string             as careteam_provider_id,
    careteam_role_code                       as careteam_role_code,
    careteam_role_display                    as careteam_role_display,
    careteam_role_system                     as careteam_role_system,

    dx1_condition_id::string                 as dx1_condition_id,
    dx2_condition_id::string                 as dx2_condition_id,

    item_sequence::number                    as item_sequence,
    item_category_code                       as item_category_code,
    item_category_display                    as item_category_display,
    item_category_system                     as item_category_system,

    product_or_service_code                  as product_or_service_code,
    product_or_service_display               as product_or_service_display,
    product_or_service_system                as product_or_service_system,
    product_or_service_text                  as product_or_service_text,

    location_code                            as location_code,
    location_display                         as location_display,
    location_system                          as location_system,

    to_decimal(to_number(net_value),         18, 6) as net_value,
    net_currency                             as net_currency,
    to_decimal(to_number(amount_allowed),    18, 6) as amount_allowed,
    to_decimal(to_number(amount_paid),       18, 6) as amount_paid,
    to_decimal(to_number(amount_copay),      18, 6) as amount_copay,
    to_decimal(to_number(amount_coinsurance),18, 6) as amount_coinsurance,
    to_decimal(to_number(amount_deductible), 18, 6) as amount_deductible,
    to_decimal(to_number(amount_denied),     18, 6) as amount_denied,

    {{ to_ts_safe('_INGESTED_TS') }}         as src__ingested_ts
  from {{ source('BRONZE_FHIR','BRONZE_FHIR_ExplanationOfBenefit') }}
  {% if is_incremental() %}
  cross join last_run
  where {{ to_ts_safe('_INGESTED_TS') }} > last_run.max_ingested_ts
  {% endif %}
),

/* ---------------- Attach keys ---------------- */
joined as (
  select
    f.*,
    px.person_sk,
    ex.encounter_sk,
    cx.claim_sk,
    pxw.payer_sk_norm,
    pxw.payer_name_norm
  from fhir f
  left join px
    on px.src_system = f.src_system
   and px.src_patient_id = f.src_patient_id
  left join ex
    on ex.src_system       = f.src_system
   and ex.src_encounter_id = f.src_encounter_id
  left join cx
    on cx.src_system    = f.src_system
   and cx.src_claim_id  = f.src_claim_id
  left join pxw
    on pxw.src_system   = f.src_system
   and pxw.src_payer_id = f.payer_id
),

final as (
  select
    {{ mkhash(["'EOB'", "src_system", "src_eob_id"]) }} as record_sk,
    *
  from joined
)

select
  /* Keys */
  record_sk,
  person_sk,
  encounter_sk,
  claim_sk,

  /* Source IDs */
  src_system,
  src_eob_id,
  src_patient_id,
  src_claim_id,
  src_encounter_id,

  /* Dates */
  created_ts, billable_start_ts, billable_end_ts, service_start_ts, service_end_ts,

  /* Claim type */
  claim_type_code, claim_type_display, claim_type_system, claim_type_norm,

  /* Status/outcome */
  status, outcome,

  /* Payer (raw + normalized) */
  payer_id, payer_display,
  payer_sk_norm, payer_name_norm,

  /* Identifiers */
  id_primary_system, id_primary_value,

  /* Careteam */
  careteam_provider_id, careteam_role_code, careteam_role_display, careteam_role_system,

  /* Dx refs */
  dx1_condition_id, dx2_condition_id,

  /* Line info */
  item_sequence, item_category_code, item_category_display, item_category_system,
  product_or_service_code, product_or_service_display, product_or_service_system, product_or_service_text,

  /* Location */
  location_code, location_display, location_system,

  /* Amounts */
  net_value, net_currency,
  amount_allowed, amount_paid, amount_copay, amount_coinsurance, amount_deductible, amount_denied,

  /* Audit */
  src__ingested_ts
from final
qualify row_number() over (
  partition by src_system, src_eob_id
  order by src__ingested_ts desc
) = 1
