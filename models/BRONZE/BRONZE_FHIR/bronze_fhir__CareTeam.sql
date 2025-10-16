{{ config(
  schema='BRONZE_FHIR',
  alias='BRONZE_FHIR_CareTeam',
  materialized='incremental',
  unique_key='ROW_ID',
  incremental_strategy='merge',
  on_schema_change='append_new_columns'
) }}

-- Base pull
with base as (
  select
    resource_id,
    raw_resource:"resource" as r
  from {{ ref('fhir_raw_entry') }}
  where resource_type = 'CareTeam'
),

-- Header fields (one per resource)
header as (
  select
    b.resource_id,

    {{ fhir_ref_to_id('b.r:"subject":"reference"::string') }}     as patient_id,
    {{ fhir_ref_to_id('b.r:"encounter":"reference"::string') }}   as encounter_id,

    b.r:"status"::string                                          as status,

    -- all NTZ
    try_to_timestamp_ntz(b.r:"period":"start"::string)             as period_start,
    try_to_timestamp_ntz(b.r:"period":"end"::string)               as period_end,

    b.r:"managingOrganization"[0]:"display"::string               as managing_org_display,
    {{ fhir_ref_to_id('b.r:"managingOrganization"[0]:"reference"::string') }} as managing_org_id,

    -- Reason (first entry if present)
    b.r:"reasonCode"[0]:"coding"[0]:"code"::string                as reason_code,
    b.r:"reasonCode"[0]:"coding"[0]:"display"::string             as reason_display,
    b.r:"reasonCode"[0]:"coding"[0]:"system"::string              as reason_system,
    b.r:"reasonCode"[0]:"text"::string                            as reason_text,

    array_size(b.r:"participant")::int                            as participant_count,

    b.r
  from base b
),

-- One row per participant
participants as (
  select
    h.resource_id,
    h.patient_id,
    h.encounter_id,
    h.status,
    h.period_start,
    h.period_end,
    h.managing_org_display,
    h.managing_org_id,
    h.reason_code,
    h.reason_display,
    h.reason_system,
    h.reason_text,
    h.participant_count,

    p.index                                                       as participant_index,  -- 0-based index from FLATTEN
    p.value                                                       as participant_v,

    -- Member
    {{ fhir_ref_to_id('p.value:"member":"reference"::string') }}  as participant_member_id,
    p.value:"member":"display"::string                            as participant_member_display,

    -- Role (first role, first coding)
    p.value:"role"[0]:"coding"[0]:"code"::string                  as participant_role_code,
    p.value:"role"[0]:"coding"[0]:"display"::string               as participant_role_display,
    p.value:"role"[0]:"coding"[0]:"system"::string                as participant_role_system,
    p.value:"role"[0]:"text"::string                              as participant_role_text

  from header h
  left join lateral flatten(input => h.r:"participant") p
)

, final as (
  select
    {{ mkhash([
      "coalesce(to_varchar(resource_id),'')",
      "coalesce(to_varchar(participant_index),'')"
    ]) }} as ROW_ID,

    resource_id,
    patient_id,
    encounter_id,
    status,

    period_start,
    period_end,

    managing_org_id,
    managing_org_display,

    reason_code,
    reason_display,
    reason_system,
    reason_text,

    participant_count,
    participant_index,

    participant_member_id,
    participant_member_display,

    participant_role_code,
    participant_role_display,
    participant_role_system,
    participant_role_text,

    current_timestamp()::timestamp_ntz as _INGESTED_TS
  from participants
)

select *
from final
{% if is_incremental() %}
where ROW_ID not in (select ROW_ID from {{ this }})
{% endif %}
