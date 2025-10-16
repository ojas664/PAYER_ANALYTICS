{{ config(
  schema='SILVER_FINANCIAL',
  alias='CLAIM_ITEM',
  materialized='incremental',
  incremental_strategy='merge',
  unique_key=['record_sk'],
  on_schema_change='sync_all_columns'
) }}

with
ex as (
  select
    src_system,
    encounter_id as src_encounter_id,  -- FIX: alias for join key
    encounter_sk
  from {{ ref('encounter_xwalk') }}
),
cx as (
  select
    src_system,
    src_claim_id,
    claim_sk,
    person_sk
  from {{ ref('claim_xwalk') }}
),

/* ------- FHIR Claim Item ------- */
fhir as (
  select
    'FHIR'                                as src_system,
    claim_id::string                      as src_claim_id,
    to_number(item_sequence)::number(12,0)            as item_sequence,
    encounter_id::string                  as src_encounter_id,
    {{ nullif_trim('product_code::string') }}             as product_code,
    {{ nullif_trim("product_display") }}                  as product_display,
    upper(trim(product_system))           as product_system,
    {{ nullif_trim("product_text") }}                     as product_text,
    to_number(diagnosis_sequence_first)::number(12,0)   as diagnosis_sequence_first,
    to_number(information_sequence_first)::number(12,0) as information_sequence_first,
    to_number(procedure_sequence_first)::number(12,0)   as procedure_sequence_first,
    'USD'                                  as net_currency,
    to_number(net_value)::number(18,6) as net_value,
    {{ to_ts_safe('_INGESTED_TS') }}       as src__ingested_ts
  from {{ source('BRONZE_FHIR','BRONZE_FHIR_ClaimItem') }}
  {% if is_incremental() %}
    where {{ to_ts_safe('_INGESTED_TS') }} >
          (select coalesce(max(src__ingested_ts),'1900-01-01') from {{ this }})
  {% endif %}
),

/* ------- CSV Transactions as Items (charges only) ------- */
csv as (
  select
    'CSV'                                 as src_system,
    claimid::string                       as src_claim_id,
    to_number(nullif(chargeid,''))::number(12,0)       as item_sequence,
    null::string                          as src_encounter_id,
    {{ nullif_trim('procedurecode::string') }}             as product_code,
    {{ nullif_trim('linenote') }}                           as product_display,
    null::string                          as product_system,
    {{ nullif_trim('notes') }}                               as product_text,
    to_number(diagnosisref1)::number(12,0)             as diagnosis_sequence_first,
    cast(null as number(12,0))              as information_sequence_first,
    cast(null as number(12,0))              as procedure_sequence_first,
    'USD'                                  as net_currency,
    to_number(amount)::number(18,6)     as net_value,
    {{ to_ts_safe('_INGESTED_TS') }}        as src__ingested_ts
  from {{ source('BRONZE_CSV','BRONZE_CSV_CLAIMS_TRANSACTIONS') }}
  where upper(type) = 'CHARGE'
  {% if is_incremental() %}
    and {{ to_ts_safe('_INGESTED_TS') }} >
        (select coalesce(max(src__ingested_ts),'1900-01-01') from {{ this }})
  {% endif %}
),

/* ------- Union ------- */
u as (
  select * from fhir
  union all
  select * from csv
),

/* ------- Attach keys ------- */
joined as (
  select
    u.*,
    ex.encounter_sk,
    cx.claim_sk,
    cx.person_sk
  from u
  left join ex
    on ex.src_system       = u.src_system
   and ex.src_encounter_id = u.src_encounter_id
  left join cx
    on cx.src_system   = u.src_system
   and cx.src_claim_id = u.src_claim_id
),

/* ------- Stable SK ------- */
final as (
  select
    {{ mkhash(["'CLMITM'", "src_system", "src_claim_id", "coalesce(to_varchar(item_sequence),'0')"]) }} as record_sk,
    *
  from joined
)

select
  record_sk,
  claim_sk,
  person_sk,
  encounter_sk,
  src_system,
  src_claim_id,
  item_sequence,
  src_encounter_id,
  product_code, product_display, product_system, product_text,
  diagnosis_sequence_first, information_sequence_first, procedure_sequence_first,
  net_currency, net_value,
  src__ingested_ts
from final
{{ is_incremental_newer_ts('src__ingested_ts') }}
qualify row_number() over (
  partition by src_system, src_claim_id, item_sequence
  order by src__ingested_ts desc
) = 1
