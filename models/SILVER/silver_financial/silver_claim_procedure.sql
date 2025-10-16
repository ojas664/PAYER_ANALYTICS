{{ config(
  schema='SILVER_FINANCIAL',
  alias='CLAIM_PROCEDURE',
  materialized='incremental',
  incremental_strategy='merge',
  unique_key=['record_sk'],
  on_schema_change='sync_all_columns'
) }}

with
/* ------- Keys from claim_xwalk (for lineage) ------- */
cx as (
  select
    src_system,
    src_claim_id,
    claim_sk,
    person_sk
  from {{ ref('claim_xwalk') }}
),

/* ------- FHIR Claim Procedure ------- */
fhir as (
  select
    'FHIR'                                as src_system,
    claim_id::string                      as src_claim_id,
    try_to_number(sequence)::number(12,0) as sequence,          -- safe numeric
    procedure_id::string                  as procedure_id,
    {{ to_ts_safe('_INGESTED_TS') }}      as src__ingested_ts
  from {{ source('BRONZE_FHIR','BRONZE_FHIR_ClaimProcedure') }}
  {% if is_incremental() %}
    where {{ to_ts_safe('_INGESTED_TS') }} >
          (select coalesce(max(src__ingested_ts),'1900-01-01') from {{ this }})
  {% endif %}
),

/* ------- (Only FHIR today) ------- */
u as (
  select * from fhir
),

/* ------- Attach claim/person keys ------- */
joined as (
  select
    u.*,
    cx.claim_sk,
    cx.person_sk
  from u
  left join cx
    on cx.src_system   = u.src_system
   and cx.src_claim_id = u.src_claim_id
),

/* ------- Stable SK ------- */
final as (
  select
    {{ mkhash([
      "'CLMPR'",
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
  src_system,
  src_claim_id,
  sequence,
  procedure_id,
  src__ingested_ts
from final
{{ is_incremental_newer_ts('src__ingested_ts') }}
qualify row_number() over (
  partition by src_system, src_claim_id, sequence
  order by src__ingested_ts desc
) = 1
