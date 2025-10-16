{{ config(
  schema='SILVER_FINANCIAL',
  alias='CLAIM_DIAGNOSIS',
  materialized='incremental',
  incremental_strategy='merge',
  unique_key=['record_sk'],
  on_schema_change='sync_all_columns'
) }}

with
/* ---------------- Claim keys ---------------- */
cx as (
  select
    src_system,
    src_claim_id,
    claim_sk,
    person_sk
  from {{ ref('claim_xwalk') }}
),

/* ---------------- FHIR ---------------- */
fhir_raw as (
  select
    'FHIR'                           as src_system,
    claim_id::string                 as src_claim_id,
    try_to_number(sequence)          as sequence,
    diagnosis_id::string             as diagnosis_id,
    {{ to_ts_safe('_INGESTED_TS') }} as src__ingested_ts
  from {{ source('BRONZE_FHIR','BRONZE_FHIR_ClaimDiagnosis') }}
  {% if is_incremental() %}
    where {{ to_ts_safe('_INGESTED_TS') }} >
          (select coalesce(max(src__ingested_ts),'1900-01-01') from {{ this }})
  {% endif %}
),

/* Join to CONDITION only to decorate the diagnosis with code/system/display when available */
fhir as (
  select
    r.src_system,
    r.src_claim_id,
    r.sequence,
    r.diagnosis_id,
    -- Decorate from silver_condition when present
    c.code        as diagnosis_code_raw,
    c.code_system as diagnosis_system_raw,
    {{ nullif_trim("c.code_display") }} as diagnosis_display_raw,
    r.src__ingested_ts
  from fhir_raw r
  left join {{ ref('silver_condition') }} c
    on c.src_system      = 'FHIR'
   and c.src_condition_id = r.diagnosis_id
),

/* ---------------- CSV ---------------- */
csv_base as (
  select
    id::string as src_claim_id,
    array_construct(
      diagnosis1, diagnosis2, diagnosis3, diagnosis4,
      diagnosis5, diagnosis6, diagnosis7, diagnosis8
    ) as diags,
    {{ to_ts_safe('_INGESTED_TS') }} as src__ingested_ts
  from {{ source('BRONZE_CSV','BRONZE_CSV_CLAIMS') }}
  {% if is_incremental() %}
    where {{ to_ts_safe('_INGESTED_TS') }} >
          (select coalesce(max(src__ingested_ts),'1900-01-01') from {{ this }})
  {% endif %}
),

csv as (
  select
    'CSV'                                 as src_system,
    b.src_claim_id,
    try_to_number(d.index + 1)            as sequence,
    d.value::string                       as diagnosis_id,
    d.value::string                       as diagnosis_code_raw,
    'http://snomed.info/sct'              as diagnosis_system_raw,
    null::string                          as diagnosis_display_raw,
    b.src__ingested_ts
  from csv_base b,
       lateral flatten(input => b.diags) d
  where d.value is not null
),

/* ---------------- Union ---------------- */
u as (
  select * from fhir
  union all
  select * from csv
),

/* ---------------- Normalize + attach keys ---------------- */
enriched as (
  select
    u.src_system,
    u.src_claim_id,
    u.sequence,
    u.diagnosis_id,

    -- Normalize system + code and provide a tidy display fallback
    upper(trim(u.diagnosis_system_raw))                             as diagnosis_system,
    {{ nullif_trim("regexp_replace(coalesce(u.diagnosis_code_raw,''),'\\s+','')") }} as diagnosis_code,
    coalesce(u.diagnosis_display_raw, u.diagnosis_code_raw)         as diagnosis_display,

    cx.claim_sk,
    cx.person_sk,

    u.src__ingested_ts
  from u
  left join cx
    on cx.src_system   = u.src_system
   and cx.src_claim_id = u.src_claim_id
),

/* ---------------- Stable SK ---------------- */
final as (
  select
    {{ mkhash(["'CLMDX'", "src_system", "src_claim_id", "to_varchar(sequence)"]) }} as record_sk,
    *
  from enriched
)

select
  record_sk,
  claim_sk,
  person_sk,
  src_system,
  src_claim_id,
  sequence,
  diagnosis_id,
  diagnosis_code,
  diagnosis_system,
  diagnosis_display,
  src__ingested_ts
from final
{{ is_incremental_newer_ts('src__ingested_ts') }}
qualify row_number() over (
  partition by src_system, src_claim_id, sequence
  order by src__ingested_ts desc
) = 1
