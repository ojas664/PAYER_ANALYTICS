{{ config(
    schema='SILVER_ID_MAPS',
    alias='PAYER_ENROLLMENT_XWALK',
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['src_system','src_patient_id','member_id_effective','src_payer_id','start_date'],
    on_schema_change='sync_all_columns'
) }}

with px as (
    select src_system, src_patient_id, person_sk
    from {{ ref('patient_xwalk') }}
),

/* ---------- CSV explicit transitions (HAS owner_name) ---------- */
csv as (
    select
        'CSV'                     as src_system,
        patient::string                as src_patient_id,
        memberid::string               as member_id,
        payer::string                 as src_payer_id,
        {{ to_date_safe('start_date') }}       as start_date,
        {{ to_date_safe('end_date') }}        as end_date,
        owner_name                  as owner_name_raw,
        {{ to_ts_safe('_INGESTED_TS') }}       as src__ingested_ts
    from {{ source('BRONZE_CSV','BRONZE_CSV_PAYER_TRANSITIONS') }}
),

/* CSV encounters/meds carry payer, no owner_name */
csv_enc as (
    select
        'CSV'                     as src_system,
        patient::string                as src_patient_id,
        null::string                 as member_id,
        payer::string                 as src_payer_id,
        {{ to_date_safe('"START"') }}         as start_date,
        {{ to_date_safe('"STOP"') }}         as end_date,
        null::string                 as owner_name_raw,
        {{ to_ts_safe('_INGESTED_TS') }}       as src__ingested_ts
    from {{ source('BRONZE_CSV','BRONZE_CSV_ENCOUNTERS') }}
    where payer is not null
),
csv_med as (
    select
        'CSV'                     as src_system,
        patient::string                as src_patient_id,
        null::string                 as member_id,
        payer::string                 as src_payer_id,
        {{ to_date_safe('"START"') }}         as start_date,
        {{ to_date_safe('"STOP"') }}         as end_date,
        null::string                 as owner_name_raw,
        {{ to_ts_safe('_INGESTED_TS') }}       as src__ingested_ts
    from {{ source('BRONZE_CSV','BRONZE_CSV_MEDICATIONS') }}
    where payer is not null
),

/* ---------- FHIR ---------- */
fhir_eob_raw as (
    select
        'FHIR'                    as src_system,
        patient_id::string              as src_patient_id,
        null::string                 as member_id,
        coalesce(payer_id::string, insurer_id::string, coverage_id::string) as src_payer_id_raw,
        {{ to_date_safe('BILLABLE_START') }}     as start_date,
        {{ to_date_safe('BILLABLE_END') }}      as end_date,
        null::string                 as owner_name_raw,
        {{ to_ts_safe('_INGESTED_TS') }}       as src__ingested_ts
    from {{ source('BRONZE_FHIR','BRONZE_FHIR_ExplanationOfBenefit') }}
),
/* clean junk coverage ids like '#coverage' */
fhir_eob as (
    select
        src_system,
        src_patient_id,
        member_id,
        case when src_payer_id_raw ilike '#coverage%' then null else src_payer_id_raw end as src_payer_id,
        start_date,
        end_date,
        owner_name_raw,
        src__ingested_ts
    from fhir_eob_raw
),

fhir_claim as (
    select
        'FHIR'                    as src_system,
        patient_id::string              as src_patient_id,
        null::string                 as member_id,
        insurance_0_coverage_id::string        as src_payer_id,
        {{ to_date_safe('BILLABLE_START_TS') }}    as start_date,
        {{ to_date_safe('BILLABLE_END_TS') }}     as end_date,
        null::string                 as owner_name_raw,
        {{ to_ts_safe('_INGESTED_TS') }}       as src__ingested_ts
    from {{ source('BRONZE_FHIR','BRONZE_FHIR_Claim') }}
),

fhir_med as (
    select
        'FHIR'                    as src_system,
        patient::string                as src_patient_id,
        null::string                 as member_id,
        payer::string                 as src_payer_id,
        {{ to_date_safe('"START"') }}         as start_date,
        {{ to_date_safe('"STOP"') }}         as end_date,
        null::string                 as owner_name_raw,
        {{ to_ts_safe('_INGESTED_TS') }}       as src__ingested_ts
    from {{ source('BRONZE_FHIR','BRONZE_FHIR_Medication') }}
    where payer is not null
),

/* ---------- HL7 (no dates) → default start from ingest ---------- */
hl7_ins as (
    select
        'HL7'                     as src_system,
        patient_id::string              as src_patient_id,
        null::string                 as member_id,
        plan_id::string                as src_payer_id,
        to_date({{ to_ts_safe('_INGESTED_TS') }})   as start_date,
        null::date                  as end_date,
        null::string                 as owner_name_raw,
        {{ to_ts_safe('_INGESTED_TS') }}       as src__ingested_ts
    from {{ source('BRONZE_HL7','BRONZE_HL7_INSURANCE') }}
),

/* ---------- UNION ---------- */
all_src as (
    select * from csv
    union all select * from csv_enc
    union all select * from csv_med
    union all select * from fhir_eob
    union all select * from fhir_claim
    union all select * from fhir_med
    union all select * from hl7_ins
),

/* ---------- Join to person key ---------- */
joined as (
    select s.*, px.person_sk
    from all_src s
    left join px
        on px.src_system   = s.src_system
       and px.src_patient_id = s.src_patient_id
),

/* ---------- Cleanup + normalize dates ---------- */
clean as (
    select
        src_system,
        {{ nullif_trim("regexp_replace(coalesce(src_patient_id,''),'[[:cntrl:]]','')") }} as src_patient_id,
        {{ nullif_trim("regexp_replace(coalesce(member_id  ,''),'[[:cntrl:]]','')") }}  as member_id,
        {{ nullif_trim("regexp_replace(coalesce(src_payer_id,''),'[[:cntrl:]]','')") }}  as src_payer_id,

        case when src_system = 'CSV'
            then {{ nullif_trim( clean_name('owner_name_raw') ) }}
            else null end                                as owner_name,

        /* ensure start exists, fallback to ingest if start/end is missing */
        coalesce(start_date, to_date(src__ingested_ts)) as start_date,
        end_date,

        person_sk,
        src__ingested_ts
    from joined
    where src_payer_id is not null
        and (start_date is not null or end_date is not null or src__ingested_ts is not null)
),

/* ---------- Attach normalized payer identity from PAYER_XWALK ---------- */
pxw as (
    select
        src_system,
        payer_id,
        payer_sk  as payer_sk_norm,
        payer_name as payer_name
    from {{ ref('payer_xwalk') }}
),

enriched as (
    select
        c.*,
        pxw.payer_sk_norm,
        pxw.payer_name
    from clean c
    left join pxw
        on pxw.src_system = c.src_system
       and pxw.payer_id  = c.src_payer_id
),

/* ---------- Stable SK ---------- */
collapsed as (
    select
        {{ mkhash([
            "'ENROLL'",
            "src_system",
            "src_patient_id",
            "coalesce(src_payer_id, 'UNK')",
            "TO_VARCHAR(start_date)"
        ]) }} as enrollment_sk,
        *
    from enriched
),

/* ---------- QA & helper columns (no modifying the base grain) ---------- */
qa as (
    select
        enrollment_sk,
        person_sk,
        src_system,
        src_patient_id,
        member_id,
        src_payer_id,
        owner_name,
        payer_sk_norm,
        payer_name,
        start_date,
        end_date,
        src__ingested_ts,

        /* helpers */
        coalesce(member_id,
            {{ mkhash(["'MBR_FBK'", "person_sk::string", "coalesce(payer_sk_norm,'NONE')"]) }}
        ) as member_id_effective, -- This is the stable, non-null ID used for uniqueness

        start_date as start_date_norm,
        end_date  as end_date_norm,

        case when end_date is not null and end_date < start_date then true else false end as bad_date_order,

        /* window to next record within SAME payer/member to detect same-plan overlaps */
        lead(start_date) over (
            partition by person_sk, payer_sk_norm, coalesce(member_id,'~') 
            order by start_date, src__ingested_ts
        ) as next_start_same_plan,

        /* analytics helpers kept from prior version */
        case when end_date is null or end_date >= current_date() then 'Active' else 'Inactive' end as enrollment_status,
        datediff('day', start_date, coalesce(end_date, current_date())) as enrollment_days
    from collapsed
),

qa2 as (
    select
        q.*,
        /* days of overlap with the next SAME payer+member record (no auto-fix) */
        case
            when q.end_date is not null
              and q.next_start_same_plan is not null
              and q.end_date > q.next_start_same_plan
            then datediff('day', q.next_start_same_plan, q.end_date)
            else 0
        end as overlap_days_same_plan,

        case
            when q.end_date is not null
              and q.next_start_same_plan is not null
              and q.end_date > q.next_start_same_plan
            then true else false
        end as has_overlap_same_plan
    from qa q
)

select
    enrollment_sk,
    person_sk,
    src_system,
    src_patient_id,
    member_id,
    member_id_effective,    
    src_payer_id,
    owner_name,
    payer_sk_norm,
    payer_name,
    start_date,
    end_date,

    /* Status/duration helpers */
    enrollment_status,
    enrollment_days,

    /* QA helpers */
    start_date_norm,
    end_date_norm,
    bad_date_order,
    has_overlap_same_plan,
    overlap_days_same_plan,

    src__ingested_ts
from qa2

{{ is_incremental_newer_ts('src__ingested_ts') }}

qualify row_number() over (
    -- IMPORTANT: partition by the unique key to de-duplicate
    partition by src_system, src_patient_id, member_id_effective, src_payer_id, start_date 
    order by src__ingested_ts desc
) = 1