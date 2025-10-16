{{ config(
  schema='SILVER_FINANCIAL',
  alias='CLAIM_SUPPORTING_INFO',
  materialized='incremental',
  incremental_strategy='merge',
  unique_key=['record_sk'],
  on_schema_change='sync_all_columns'
) }}

with
/* ------- Keys from claim_xwalk (lineage) ------- */
cx as (
  select
    src_system,
    src_claim_id,
    claim_sk,
    person_sk
  from {{ ref('claim_xwalk') }}
),

/* ------- Optional: encounter link if value_reference_id is an Encounter id ------- */
ex as (
  select
    src_system,
    encounter_id as src_encounter_id,
    encounter_sk
  from {{ ref('encounter_xwalk') }}
),

/* ------- FHIR Claim Supporting Info ------- */
fhir as (
  select
    'FHIR'                                   as src_system,
    claim_id::string                         as src_claim_id,
    try_to_number(sequence)::number(12,0)    as sequence,          -- robust numeric
    category_code                            as category_code,
    category_system                          as category_system,
    value_reference_id::string               as value_reference_id, -- id (e.g., Encounter/Obs/etc.)
    {{ to_ts_safe('_INGESTED_TS') }}         as src__ingested_ts
  from {{ source('BRONZE_FHIR','BRONZE_FHIR_ClaimSupportingInfo') }}
  {% if is_incremental() %}
    where {{ to_ts_safe('_INGESTED_TS') }} >
          (select coalesce(max(src__ingested_ts),'1900-01-01') from {{ this }})
  {% endif %}
),

/* ------- Only FHIR today ------- */
u as (
  select * from fhir
),

/* ------- Attach claim/person + optional encounter ------- */
joined as (
  select
    u.*,
    cx.claim_sk,
    cx.person_sk,
    ex.encounter_sk
  from u
  left join cx
    on cx.src_system   = u.src_system
   and cx.src_claim_id = u.src_claim_id
  left join ex
    on ex.src_system        = u.src_system
   and ex.src_encounter_id  = u.value_reference_id   -- best-effort; ok if null
),

/* ------- Stable SK ------- */
final as (
  select
    {{ mkhash([
      "'CLMSI'",
      "src_system",
      "src_claim_id",
      "coalesce(to_varchar(sequence),'0')"
    ]) }} as record_sk,
    *
  from joined
)

select
  record_sk,
  claim_sk,
  person_sk,
  encounter_sk,               -- may be null if value_reference_id isn’t an Encounter
  src_system,
  src_claim_id,
  sequence,
  category_code,
  category_system,
  value_reference_id,
  src__ingested_ts
from final
{{ is_incremental_newer_ts('src__ingested_ts') }}
qualify row_number() over (
  partition by src_system, src_claim_id, sequence
  order by src__ingested_ts desc
) = 1
