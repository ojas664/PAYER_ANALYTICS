{{ config(
  schema='SILVER_CLINICAL',
  alias='ORDERS',
  materialized='incremental',
  incremental_strategy='merge',
  unique_key=['record_sk'],
  on_schema_change='sync_all_columns'
) }}

with px as (
  select src_system, src_patient_id, person_sk
  from {{ ref('patient_xwalk') }}
),
ex as (
  -- NOTE: encounter_xwalk has ENCOUNTER_ID; alias to src_encounter_id
  select
    src_system,
    encounter_id as src_encounter_id,
    encounter_sk
  from {{ ref('encounter_xwalk') }}
),
pr as (
  select src_system, src_provider_id, provider_sk
  from {{ ref('provider_xwalk') }}
),

/* ---------------- HL7 Orders (ORM/ORC) ---------------- */
hl7 as (
  select
    'HL7'                                        as src_system,
    order_id::string                             as src_order_id,
    patient_id::string                           as src_patient_id,
    encounter_id::string                         as src_encounter_id,

    'SERVICE'                                    as order_type,

    svc_code::string                             as order_code,
    svc_text                                     as order_display,
    null::string                                 as order_system,

    upper(trim(order_status))                    as status,
    upper(trim(order_control))                   as control,
    priority_code::string                        as priority_code,
    priority                                     as priority_display,

    {{ to_ts_safe('ORDER_TS_TZ') }}              as authored_ts,

    ordering_provider_id::string                 as requester_id_raw,
    ordering_provider_name                       as requester_display,

    null::string                                 as intent,
    null::string                                 as category_code,
    null::string                                 as category_display,
    null::string                                 as category_system,
    null::string                                 as category_text,
    null::string                                 as reason_code,
    null::string                                 as reason_system,
    null::string                                 as reason_display,
    null::string                                 as reason_text,

    {{ to_ts_safe('_INGESTED_TS') }}             as src__ingested_ts
  from {{ source('BRONZE_HL7','BRONZE_HL7_ORDER') }}
),

/* ---------------- FHIR MedicationRequest as Orders ---------------- */
fhir_medreq as (
  select
    'FHIR'                                       as src_system,
    resource_id::string                          as src_order_id,
    patient::string                              as src_patient_id,
    encounter::string                            as src_encounter_id,

    'MEDICATION'                                 as order_type,

    medication_code::string                      as order_code,
    medication_display                           as order_display,
    medication_system                            as order_system,

    upper(trim(status))                          as status,
    null::string                                 as control,
    null::string                                 as priority_code,
    null::string                                 as priority_display,

    {{ to_ts_safe('authored_on') }}              as authored_ts,

    requester_id                                 as requester_id_raw,
    requester_display                            as requester_display,

    upper(trim(intent))                          as intent,
    category_code::string                        as category_code,
    category_display                             as category_display,
    category_system                              as category_system,
    category_text                                as category_text,

    reason_code::string                          as reason_code,
    reason_system                                as reason_system,
    reason_display                               as reason_display,
    reason_text                                  as reason_text,

    {{ to_ts_safe('_INGESTED_TS') }}             as src__ingested_ts
  from {{ source('BRONZE_FHIR','BRONZE_FHIR_MedicationRequest') }}
),

u as (
  select * from hl7
  union all
  select * from fhir_medreq
),

/* ---------------- Join to Crosswalks ---------------- */
linked as (
  select
    u.*,
    px.person_sk,
    ex.encounter_sk,

    /* normalize provider id for join */
    coalesce(
      {{ id_value('requester_id_raw') }},
      split_part(requester_id_raw, '|', 2),
      requester_id_raw
    )::string as requester_id_norm
  from u
  left join px
    on px.src_system     = u.src_system
   and px.src_patient_id = u.src_patient_id
  left join ex
    on ex.src_system       = u.src_system
   and ex.src_encounter_id = u.src_encounter_id
),

with_provider as (
  select
    l.*,
    pr.provider_sk as ordering_provider_sk
  from linked l
  left join pr
    on pr.src_system    = l.src_system
   and pr.src_provider_id = l.requester_id_norm
),

final as (
  select
    {{ mkhash(["'ORDR'", "src_system", "src_order_id"]) }} as record_sk,
    *
  from with_provider
)

select
  record_sk,
  person_sk,
  encounter_sk,
  ordering_provider_sk,

  src_system,
  src_order_id,
  src_patient_id,
  src_encounter_id,

  order_type,
  order_code, order_display, order_system,
  status, control,
  priority_code, priority_display,
  authored_ts,

  requester_id_raw, requester_id_norm, requester_display,

  intent,
  category_code, category_display, category_system, category_text,
  reason_code, reason_display, reason_system, reason_text,

  src__ingested_ts
from final
{{ is_incremental_newer_ts('src__ingested_ts') }}
qualify row_number() over (
  partition by src_system, src_order_id
  order by src__ingested_ts desc
) = 1
