{{ config(
  schema='SILVER_CLINICAL',
  alias='PROVENANCE',
  materialized='incremental',
  incremental_strategy='merge',
  unique_key=['record_sk'],
  on_schema_change='sync_all_columns'
) }}

with fhir as (
  select
    'FHIR'                                  as src_system,
    resource_id::string                     as src_provenance_id,

    {{ to_ts_safe('recorded_ts') }}         as recorded_ts,
    try_to_number(agent_count)              as agent_count,
    {{ nullif_trim('first_agent_type') }}   as first_agent_type,
    first_agent_who_ref                     as first_agent_who_ref_raw,

    {{ id_system('first_agent_who_ref') }}  as first_agent_who_system,
    {{ id_value('first_agent_who_ref') }}   as first_agent_who_id,

    {{ nullif_trim('first_target_id') }}    as first_target_id_raw,

    case
      when regexp_like(first_target_id, '^[A-Za-z]+/[A-Za-z0-9\\-\\.]+$')
        then split_part(first_target_id, '/', 1)
      else null
    end                                       as first_target_resource_type,
    case
      when regexp_like(first_target_id, '^[A-Za-z]+/[A-Za-z0-9\\-\\.]+$')
        then split_part(first_target_id, '/', 2)
      else null
    end                                       as first_target_id_norm,

    try_to_number(target_count)              as target_count,

    {{ to_ts_safe('_INGESTED_TS') }}         as src__ingested_ts
  from {{ source('BRONZE_FHIR','BRONZE_FHIR_Provenance') }}
),

u as (select * from fhir),

/* -------- target lookups (only the minimal keys we need) -------- */
obs_t as (
  select 'FHIR' as src_system, src_observation_id as src_id, person_sk, encounter_sk
  from {{ ref('silver_observation') }}
),
docref_t as (
  select 'FHIR' as src_system, src_document_id as src_id, person_sk, encounter_sk
  from {{ ref('silver_document_reference') }}
),
drpt_t as (
  select 'FHIR' as src_system, src_report_id as src_id, person_sk, encounter_sk
  from {{ ref('silver_diagnostic_report') }}
),
img_t as (
  select 'FHIR' as src_system, src_study_id as src_id, person_sk, encounter_sk
  from {{ ref('silver_imaging_study') }}
),
immu_t as (
  select 'FHIR' as src_system, src_imm_id as src_id, person_sk, encounter_sk
  from {{ ref('silver_immunization') }}
),
mrx_t as (
  select 'FHIR' as src_system, src_request_id as src_id, person_sk, encounter_sk
  from {{ ref('silver_medication_request') }}
),
dev_t as (
  select 'FHIR' as src_system, src_device_id as src_id, person_sk, encounter_sk
  from {{ ref('silver_device') }}
),
proc_t as (
  select 'FHIR' as src_system, src_procedure_id as src_id, person_sk, encounter_sk
  from {{ ref('silver_procedure') }}
),
ord_t as (
  select 'FHIR' as src_system, src_order_id as src_id, person_sk, encounter_sk
  from {{ ref('silver_order') }}
),
eob_t as (
  select 'FHIR' as src_system, src_eob_id as src_id, person_sk, null::variant as encounter_sk
  from {{ ref('silver_explanation_of_benefit') }}
),

/* -------- provider xwalk for agent -------- */
pr as (
  select src_system, src_provider_id, provider_sk
  from {{ ref('provider_xwalk') }}
),

/* -------- join to targets conditionally by resource type -------- */
linked as (
  select
    u.*,

    -- Join keys
    coalesce(u.first_target_id_norm, u.first_target_id_raw) as tgt_id,

    -- Observation
    o.person_sk    as obs_person_sk,
    o.encounter_sk as obs_encounter_sk,

    -- DocumentReference
    d.person_sk    as doc_person_sk,
    d.encounter_sk as doc_encounter_sk,

    -- DiagnosticReport
    r.person_sk    as drpt_person_sk,
    r.encounter_sk as drpt_encounter_sk,

    -- ImagingStudy
    i.person_sk    as img_person_sk,
    i.encounter_sk as img_encounter_sk,

    -- Immunization
    im.person_sk   as immu_person_sk,
    im.encounter_sk as immu_encounter_sk,

    -- MedicationRequest
    mr.person_sk   as mrx_person_sk,
    mr.encounter_sk as mrx_encounter_sk,

    -- Device
    dv.person_sk   as dev_person_sk,
    dv.encounter_sk as dev_encounter_sk,

    -- Procedure
    pc.person_sk   as proc_person_sk,
    pc.encounter_sk as proc_encounter_sk,

    -- Orders
    od.person_sk   as ord_person_sk,
    od.encounter_sk as ord_encounter_sk,

    -- EOB (no encounter in our SILVER_EOB)
    eb.person_sk   as eob_person_sk,

    -- Agent provider
    pr.provider_sk as agent_provider_sk

  from u
  /* Observation */
  left join obs_t o
    on u.first_target_resource_type = 'Observation'
   and o.src_system = u.src_system
   and o.src_id = coalesce(u.first_target_id_norm, u.first_target_id_raw)

  /* DocumentReference */
  left join docref_t d
    on u.first_target_resource_type = 'DocumentReference'
   and d.src_system = u.src_system
   and d.src_id = coalesce(u.first_target_id_norm, u.first_target_id_raw)

  /* DiagnosticReport */
  left join drpt_t r
    on u.first_target_resource_type = 'DiagnosticReport'
   and r.src_system = u.src_system
   and r.src_id = coalesce(u.first_target_id_norm, u.first_target_id_raw)

  /* ImagingStudy */
  left join img_t i
    on u.first_target_resource_type = 'ImagingStudy'
   and i.src_system = u.src_system
   and i.src_id = coalesce(u.first_target_id_norm, u.first_target_id_raw)

  /* Immunization */
  left join immu_t im
    on u.first_target_resource_type = 'Immunization'
   and im.src_system = u.src_system
   and im.src_id = coalesce(u.first_target_id_norm, u.first_target_id_raw)

  /* MedicationRequest */
  left join mrx_t mr
    on u.first_target_resource_type = 'MedicationRequest'
   and mr.src_system = u.src_system
   and mr.src_id = coalesce(u.first_target_id_norm, u.first_target_id_raw)

  /* Device */
  left join dev_t dv
    on u.first_target_resource_type = 'Device'
   and dv.src_system = u.src_system
   and dv.src_id = coalesce(u.first_target_id_norm, u.first_target_id_raw)

  /* Procedure */
  left join proc_t pc
    on u.first_target_resource_type = 'Procedure'
   and pc.src_system = u.src_system
   and pc.src_id = coalesce(u.first_target_id_norm, u.first_target_id_raw)

  /* Orders */
  left join ord_t od
    on u.first_target_resource_type = 'Orders'
   and od.src_system = u.src_system
   and od.src_id = coalesce(u.first_target_id_norm, u.first_target_id_raw)

  /* ExplanationOfBenefit */
  left join eob_t eb
    on u.first_target_resource_type = 'ExplanationOfBenefit'
   and eb.src_system = u.src_system
   and eb.src_id = coalesce(u.first_target_id_norm, u.first_target_id_raw)

  /* Agent -> Provider SK (only for FHIR/NPI style; safe generic join as well) */
  left join pr
    on pr.src_system = u.src_system
   and pr.src_provider_id = u.first_agent_who_id
),

coalesced as (
  select
    *,
    coalesce(
      obs_person_sk, doc_person_sk, drpt_person_sk, img_person_sk,
      immu_person_sk, mrx_person_sk, dev_person_sk, proc_person_sk,
      ord_person_sk, eob_person_sk
    ) as person_sk,

    coalesce(
      obs_encounter_sk, doc_encounter_sk, drpt_encounter_sk, img_encounter_sk,
      immu_encounter_sk, mrx_encounter_sk, dev_encounter_sk, proc_encounter_sk,
      ord_encounter_sk
    ) as encounter_sk
  from linked
),

final as (
  select
    {{ mkhash(["'PRV'", "src_system", "src_provenance_id"]) }} as record_sk,
    *
  from coalesced
)

select
  record_sk,
  /* resolved keys */
  person_sk,
  encounter_sk,
  agent_provider_sk,

  /* core */
  src_system,
  src_provenance_id,
  recorded_ts,
  agent_count,
  first_agent_type,

  /* agent who (raw + normalized) */
  first_agent_who_ref_raw,
  first_agent_who_system,
  first_agent_who_id,

  /* target (raw + parsed) */
  first_target_id_raw,
  first_target_resource_type,
  first_target_id_norm,

  target_count,
  src__ingested_ts
from final
{{ is_incremental_newer_ts('src__ingested_ts') }}
qualify row_number() over (
  partition by src_system, src_provenance_id
  order by src__ingested_ts desc
) = 1
