{{ config(
  schema='SILVER_FINANCIAL',
  alias='CLAIM',
  materialized='incremental',
  incremental_strategy='merge',
  unique_key=['record_sk'],
  on_schema_change='sync_all_columns'
) }}

with
/* =========================
   Person & Claim keys
   ========================= */
px as (
  select src_system, src_patient_id, person_sk
  from {{ ref('patient_xwalk') }}
),
cx as (
  select src_system, src_claim_id, claim_sk
  from {{ ref('claim_xwalk') }}
),

/* =========================
   Transactions Aggregation (CSV)
   ========================= */
tx_src as (
  select
    claimid::string                      as src_claim_id,
    type::string                         as txn_type,
    {{ date_any('"FROMDATE"') }}         as post_date,
    case
      when upper(TYPE) in ('CHARGE','CHARGES','BILLED','BILL','CLAIM')
        then coalesce(to_number(AMOUNT), to_number(UNITAMOUNT) * to_number(UNITS))
      when upper(TYPE) in ('PAYMENT','PAY','PATIENT_PAYMENT','INSURANCE_PAYMENT','REFUND')
        then to_number(PAYMENTS)
      when upper(TYPE) in ('ADJUSTMENT','ADJ','WRITE_OFF','CREDIT')
        then to_number(ADJUSTMENTS)
      when upper(TYPE) in ('TRANSFEROUT','TRANSFERIN','TRANSFER')
        then to_number(TRANSFERS)
      else coalesce(to_number(AMOUNT), to_number(PAYMENTS), to_number(ADJUSTMENTS), to_number(TRANSFERS), 0)
    end::number(38,4)                    as amount_num
  from {{ source('BRONZE_CSV','BRONZE_CSV_CLAIMS_TRANSACTIONS') }}
),
tx_norm as (
  select
    src_claim_id,
    upper(coalesce(txn_type,'')) as txn_type_u,
    amount_num                   as amt_abs,
    post_date
  from tx_src
),
tx_signed as (
  select
    src_claim_id,
    post_date,
    case
      when txn_type_u in ('CHARGE','CHARGES','BILLED','BILL','CLAIM') then  abs(amt_abs)
      when txn_type_u in ('PAYMENT','PAY','PATIENT_PAYMENT','INSURANCE_PAYMENT','REFUND') then -abs(amt_abs)
      when txn_type_u in ('ADJUSTMENT','ADJ','WRITE_OFF','CREDIT') then -abs(amt_abs)
      when txn_type_u = 'TRANSFEROUT' then -abs(amt_abs)
      when txn_type_u = 'TRANSFERIN'  then  abs(amt_abs)
      else 0
    end as signed_amt,
    case when txn_type_u in ('CHARGE','CHARGES','BILLED','BILL','CLAIM') then abs(amt_abs) else 0 end as charge_amt,
    case when txn_type_u in ('PAYMENT','PAY','PATIENT_PAYMENT','INSURANCE_PAYMENT','REFUND') then abs(amt_abs) else 0 end as payment_amt,
    case when txn_type_u in ('ADJUSTMENT','ADJ','WRITE_OFF','CREDIT') then abs(amt_abs) else 0 end as adjustment_amt
  from tx_norm
),
tx_agg as (
  select
    src_claim_id,
    sum(charge_amt)     as billed_total,
    sum(payment_amt)    as payment_total,
    sum(adjustment_amt) as adjustment_total,
    sum(signed_amt)     as outstanding_from_txn,
    max(post_date)      as last_txn_date
  from tx_signed
  group by src_claim_id
),

/* =========================
   FHIR Claim
   ========================= */
fhir as (
  select
    'FHIR'                                    as src_system,
    claim_id::string                          as src_claim_id,
    patient_id::string                        as src_patient_id,
    patient_display,
    patient_reference,
    status,
    claim_use,
    type_code                                 as claim_type_code,
    type_system                               as claim_type_system,
    {{ to_ts_safe('created_ts') }}            as created_ts,
    {{ to_ts_safe('billable_start_ts') }}     as billable_start_ts,
    {{ to_ts_safe('billable_end_ts') }}       as billable_end_ts,
    provider_display,
    provider_id,
    facility_display,
    facility_id,
    priority_code,
    priority_system,
    prescription_reference,
    prescription_id,
    total_currency,
    coalesce(
      to_number(regexp_replace(total_value::string, '[^0-9.\\-]', '')),
      0
    )::number(38,2)                           as total_value,
    to_number(insurance_0_sequence::string)::number(38,0)  as insurance_0_sequence,
    case
      when insurance_0_focal is null then false
      when lower(insurance_0_focal::string) in ('1','true','t','y','yes') then true
      when insurance_0_focal = true then true
      else false
    end                                        as insurance_0_focal,
    insurance_0_coverage_display,
    insurance_0_coverage_id,  -- may equal payer_id OR payer_sk depending on upstream
    to_number(diagnosis_count::string)::number(38,0)       as diagnosis_count,
    to_number(procedure_count::string)::number(38,0)       as procedure_count,
    to_number(item_count::string)::number(38,0)            as item_count,
    to_number(supporting_info_count::string)::number(38,0) as supporting_info_count,
    {{ to_ts_safe('_INGESTED_TS') }}                       as src__ingested_ts
  from {{ source('BRONZE_FHIR','BRONZE_FHIR_Claim') }}
  {% if is_incremental() %}
    where {{ to_ts_safe('_INGESTED_TS') }} >
          (select coalesce(max(src__ingested_ts),'1900-01-01') from {{ this }})
  {% endif %}
),

/* =========================
   CSV Claim (with TXN join)
   ========================= */
csv as (
  with src as (
    select
      id::string                        as src_claim_id,
      patientid::string                 as src_patient_id,
      coalesce(statusp, status1, status2) as status,
      healthcareclaimtypeid1::string    as claim_type_code,
      providerid::string                as provider_id,
      departmentid::string              as facility_id,
      primarypatientinsuranceid::string as insurance_0_coverage_id,
      {{ date_any('"SERVICEDATE"') }}   as service_date,
      outstandingp, outstanding1, outstanding2,
      diagnosis1, diagnosis2, diagnosis3, diagnosis4,
      diagnosis5, diagnosis6, diagnosis7, diagnosis8,
      _INGESTED_TS
    from {{ source('BRONZE_CSV','BRONZE_CSV_CLAIMS') }}
    {% if is_incremental() %}
      where {{ to_ts_safe('_INGESTED_TS') }} >
            (select coalesce(max(src__ingested_ts),'1900-01-01') from {{ this }})
    {% endif %}
  ),
  fallback_amt as (
    select
      src_claim_id,
      src_patient_id,
      status,
      claim_type_code,
      provider_id,
      facility_id,
      insurance_0_coverage_id,
      service_date,
      diagnosis1, diagnosis2, diagnosis3, diagnosis4,
      diagnosis5, diagnosis6, diagnosis7, diagnosis8,
      _INGESTED_TS,
      coalesce(outstandingp::string, outstanding1::string, outstanding2::string) as amount_raw,
      (
        coalesce(
          try_to_number(
            regexp_replace(
              regexp_replace(
                regexp_replace(nvl(coalesce(outstandingp::string, outstanding1::string, outstanding2::string),''), '\\(|\\)', ''),
                '\\s*CR\\s*$|\\s*DR\\s*$','',1,0,'i'
              ),
              '[^0-9.\\-]', ''
            )
          ),
          0
        )
        *
        case
          when regexp_like(upper(coalesce(outstandingp::string, outstanding1::string, outstanding2::string)),'(^|\\s)CR\\s*$')
            or regexp_like(coalesce(outstandingp::string, outstanding1::string, outstanding2::string),'^\\s*\\(.*\\)\\s*$')
          then -1 else 1 end
      )::number(38,2) as legacy_outstanding
    from src
  )
  select
    'CSV'                                as src_system,
    s.src_claim_id,
    s.src_patient_id,
    null::string                         as patient_display,
    null::string                         as patient_reference,
    s.status,
    'claim'                              as claim_use,
    s.claim_type_code,
    null::string                         as claim_type_system,
    s.service_date::timestamp_ntz        as created_ts,
    s.service_date::timestamp_ntz        as billable_start_ts,
    s.service_date::timestamp_ntz        as billable_end_ts,
    null::string                         as provider_display,
    s.provider_id,
    null::string                         as facility_display,
    s.facility_id,
    null::string                         as priority_code,
    null::string                         as priority_system,
    null::string                         as prescription_reference,
    null::string                         as prescription_id,
    'USD'                                as total_currency,
    coalesce(t.outstanding_from_txn, f.legacy_outstanding, 0)::number(38,2) as total_value,
    1::number(38,0)                      as insurance_0_sequence,
    true                                 as insurance_0_focal,
    null::string                         as insurance_0_coverage_display,
    s.insurance_0_coverage_id,
    (
      (case when s.diagnosis1 is not null then 1 else 0 end) +
      (case when s.diagnosis2 is not null then 1 else 0 end) +
      (case when s.diagnosis3 is not null then 1 else 0 end) +
      (case when s.diagnosis4 is not null then 1 else 0 end) +
      (case when s.diagnosis5 is not null then 1 else 0 end) +
      (case when s.diagnosis6 is not null then 1 else 0 end) +
      (case when s.diagnosis7 is not null then 1 else 0 end) +
      (case when s.diagnosis8 is not null then 1 else 0 end)
    )::number(38,0)                      as diagnosis_count,
    null::number(38,0)                   as procedure_count,
    null::number(38,0)                   as item_count,
    null::number(38,0)                   as supporting_info_count,
    s._INGESTED_TS                       as src__ingested_ts
  from src s
  left join tx_agg t on t.src_claim_id = s.src_claim_id
  left join fallback_amt f on f.src_claim_id = s.src_claim_id
),

/* =========================
   UNION
   ========================= */
u as (
  select * from fhir
  union all
  select * from csv
),

/* =========================
   PAYER XWALK — allow join by payer_id OR payer_sk
   ========================= */
pxw_any as (
  -- key_type = 'ID' exposes payer_id; key_type = 'SK' exposes payer_sk to the same column alias "payer_key"
  select src_system, payer_id as payer_key, payer_sk as payer_sk_norm, payer_name as payer_name_norm
  from {{ ref('payer_xwalk') }}
  union all
  select src_system, payer_sk as payer_key, payer_sk as payer_sk_norm, payer_name as payer_name_norm
  from {{ ref('payer_xwalk') }}
),

/* =========================
   Attach person, claim_sk, and payer
   ========================= */
joined as (
  select
    u.*,
    cx.claim_sk,
    px.person_sk,
    p.payer_sk_norm,
    p.payer_name_norm
  from u
  left join cx
    on cx.src_system   = u.src_system
   and cx.src_claim_id = u.src_claim_id
  left join px
    on px.src_system     = u.src_system
   and px.src_patient_id = u.src_patient_id
  left join pxw_any p
    on p.src_system = u.src_system
   and p.payer_key  = u.insurance_0_coverage_id
),

/* =========================
   Deterministic claim record key
   ========================= */
final as (
  select
    {{ mkhash(["'CLM'", "src_system", "src_claim_id"]) }} as record_sk,
    *
  from joined
)

select
  record_sk,
  claim_sk,                -- lineage to CLAIM_XWALK
  person_sk,               -- lineage to the person
  src_system,
  src_claim_id,
  src_patient_id,
  patient_display, patient_reference,
  UPPER(status) as status, 
  claim_use,
  
   case
    when claim_type_code in ('1') then 'professional'
    when claim_type_code in ('2') then 'pharmacy'
    when claim_type_code in ('3') then 'institutional'
    else claim_type_code
  end as claim_type_code,
  claim_type_system,
  created_ts, billable_start_ts, billable_end_ts,
  provider_display, provider_id,
  facility_display, facility_id,
  priority_code, priority_system,
  prescription_reference, prescription_id,
  total_currency, total_value,
  insurance_0_sequence, insurance_0_focal,
  insurance_0_coverage_display, insurance_0_coverage_id,
  payer_sk_norm, payer_name_norm,       -- normalized payer
  diagnosis_count, procedure_count, item_count, supporting_info_count,
  src__ingested_ts
from final
{{ is_incremental_newer_ts('src__ingested_ts') }}
qualify row_number() over (
  partition by src_system, src_claim_id
  order by src__ingested_ts desc
) = 1
