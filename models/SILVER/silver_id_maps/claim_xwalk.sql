{{ config(
 schema='SILVER_ID_MAPS',
 alias='CLAIM_XWALK',
 materialized='incremental',
 incremental_strategy='merge',
 unique_key=['claim_sk'],
 on_schema_change='sync_all_columns'
) }}

-- ===========
-- Lookups
-- ===========
with px as (
 select src_system, src_patient_id, person_sk
 from {{ ref('patient_xwalk') }}
),
ex as (
 select src_system, encounter_id as src_encounter_id, encounter_sk
 from {{ ref('encounter_xwalk') }}
),
pxw as (
 select src_system, payer_id, payer_sk as payer_sk_norm, payer_name
 from {{ ref('payer_xwalk') }}
),
enroll as (
 select person_sk, payer_sk_norm, start_date, end_date
 from {{ ref('payer_enrollment_xwalk') }}
),

-- ===========
-- FHIR claims
-- ===========
fhir as (
 select
  'FHIR'                   as src_system,
  claim_id::string              as src_claim_id,
  patient_id::string             as src_patient_id,
  null::string                as src_encounter_id, -- not present in FHIR feed
  {{ to_ts_safe('billable_start_ts') }}    as start_ts,
  {{ to_ts_safe('billable_end_ts') }}     as end_ts,

  insurance_0_coverage_id::string       as src_payer_id,
  insurance_0_payer_display          as src_payer_display,

  {{ to_ts_safe('_INGESTED_TS') }}      as src__ingested_ts
 from {{ source('BRONZE_FHIR','BRONZE_FHIR_Claim') }}
 {% if is_incremental() %}
  where {{ to_ts_safe('_INGESTED_TS') }} >
     (select max(src__ingested_ts) from {{ this }})
 {% endif %}
),
fhir_mapped as (
 select
  f.*,
  px.person_sk,
  pxw.payer_sk_norm,
  pxw.payer_name,
  /* bucket */
  case
   when f.src_payer_id is null then 'Unknown'
   when pxw.payer_sk_norm is not null then 'Mapped'
   else 'Unmapped'
  end as payer_map_bucket
 from fhir f
 left join px
  on px.src_system = 'FHIR'
 and px.src_patient_id = f.src_patient_id
 left join pxw
  on pxw.src_system = 'FHIR'
 and pxw.payer_id  = f.src_payer_id
),
fhir_final as (
 select
  {{ mkhash(["'CLM'","src_system","src_claim_id"]) }} as claim_sk,
  person_sk,
  null::string                    as encounter_sk,
  src_system, src_claim_id, src_patient_id, src_encounter_id,
  start_ts, end_ts,
  src_payer_id, payer_sk_norm, payer_name, payer_map_bucket,
  src__ingested_ts
 from fhir_mapped
),

-- ===========
-- CSV claims (with enrichment)
-- ===========
csv_raw as (
 select
  'CSV'                     as src_system,
  id::string                  as src_claim_id,
  patientid::string               as src_patient_id,
  appointmentid::string             as src_encounter_id,

  -- payer ids from CSV; choose primary → secondary
  coalesce(primarypatientinsuranceid, '')    as payer_id_primary_raw,
  coalesce(secondarypatientinsuranceid, '')   as payer_id_secondary_raw,

  {{ to_date_safe('servicedate') }}::timestamp_ntz as start_ts,
  {{ to_date_safe('servicedate') }}::timestamp_ntz as end_ts, -- single-day service, use service date

  {{ to_ts_safe('_INGESTED_TS') }}       as src__ingested_ts
 from {{ source('BRONZE_CSV','BRONZE_CSV_CLAIMS') }}
 {% if is_incremental() %}
  -- FIX APPLIED: Use max(src__ingested_ts) for safe incremental filtering
  where {{ to_ts_safe('_INGESTED_TS') }} >
     (select max(src__ingested_ts) from {{ this }})
 {% endif %}
),
csv_norm as (
 select
  c.*,
  -- strip control chars and pick primary→secondary
  nullif(regexp_replace(
   coalesce(payer_id_primary_raw, payer_id_secondary_raw), '[[:cntrl:]]',''
  ), '') as src_payer_id,

  case
   when coalesce(payer_id_primary_raw,'') = '' and coalesce(payer_id_secondary_raw,'') = '' then 1
   else 0
  end as payer_id_blank
 from csv_raw c
),
csv_join_person as (
 select n.*, px.person_sk
 from csv_norm n
 left join px
  on px.src_system = 'CSV'
 and px.src_patient_id = n.src_patient_id
),
csv_map_direct as (
 select
  p.*,
  pxw.payer_sk_norm   as payer_sk_norm_direct,
  pxw.payer_name     as payer_name_direct
 from csv_join_person p
 left join pxw
  on pxw.src_system = 'CSV'
 and pxw.payer_id  = p.src_payer_id
),
csv_infer_enrollment as (
 select
  d.*,
  e.payer_sk_norm    as payer_sk_norm_inferred
 from csv_map_direct d
 left join enroll e
  on e.person_sk = d.person_sk
 and d.start_ts::date
   between e.start_date and coalesce(e.end_date, '2999-12-31')
),
csv_join_enc as (
 select
  i.*,
  ex.encounter_sk
 from csv_infer_enrollment i
 left join ex
  on ex.src_system   = 'CSV'
 and ex.src_encounter_id = i.src_encounter_id
),
csv_final as (
 select
  {{ mkhash(["'CLM'","src_system","src_claim_id"]) }} as claim_sk,
  person_sk,
  encounter_sk,
  src_system, src_claim_id, src_patient_id, src_encounter_id,
  start_ts, end_ts,

  src_payer_id,
  coalesce(payer_sk_norm_direct, payer_sk_norm_inferred) as payer_sk_norm,
  coalesce(payer_name_direct, 'Not available')     as payer_name,

  case
   when coalesce(payer_sk_norm_direct, payer_sk_norm_inferred) is not null then 'Mapped'
   when payer_id_blank = 1 then 'Unknown'
   else 'Unmapped'
  end as payer_map_bucket,

  src__ingested_ts
 from csv_join_enc
),

-- ===========
-- UNION
-- ===========
u as (
 select * from fhir_final
 union all
 select * from csv_final
)

select
 claim_sk,
 person_sk,
 encounter_sk,
 src_system,
 src_claim_id,
 src_patient_id,
 src_encounter_id,
 start_ts,
 end_ts,
 src_payer_id,
 payer_sk_norm,
 payer_name,
 payer_map_bucket,
 src__ingested_ts
from u
{{ is_incremental_newer_ts('src__ingested_ts') }}
qualify row_number() over (
 partition by src_system, src_claim_id
 order by src__ingested_ts desc
) = 1