{{ config(
  schema='SILVER_CLINICAL',
  alias='CARETEAM',
  materialized='incremental',
  incremental_strategy='merge',
  unique_key=['record_sk'],
  on_schema_change='sync_all_columns'
) }}

with
/* -----------------------------------------------------------
   Patient & Encounter keys
----------------------------------------------------------- */
px as (
  select src_system, src_patient_id, person_sk
  from {{ ref('patient_xwalk') }}
),
ex as (
  select
    src_system,
    encounter_id as src_encounter_id,  -- <-- fix: alias from encounter_xwalk
    encounter_sk
  from {{ ref('encounter_xwalk') }}
),

/* -----------------------------------------------------------
   FHIR CareTeam (raw → normalized)
----------------------------------------------------------- */
fhir_base as (
  select
    'FHIR'                         as src_system,
    resource_id::string            as src_careteam_id,
    patient_id::string             as src_patient_id,
    encounter_id::string           as src_encounter_id,

    upper(trim(status))            as status,

    {{ to_ts_safe('period_start') }} as period_start_ts,
    {{ to_ts_safe('period_end') }}   as period_end_ts,

    managing_org_id::string        as managing_org_id_raw,
    {{ nullif_trim("regexp_replace(trim(regexp_replace(coalesce(managing_org_display,''),'[[:space:]]+',' ')),'[[:cntrl:]]','')") }}
                                   as managing_org_display,

    try_to_number(participant_count)  as participant_count,
    try_to_number(participant_index)  as participant_index,

    participant_member_id::string      as participant_member_id_raw,
    case
      when participant_member_id like '%|%' then split_part(participant_member_id,'|',1)
      else null
    end                             as participant_member_system_raw,
    case
      when participant_member_id like '%|%' then split_part(participant_member_id,'|',2)
      else participant_member_id
    end                             as participant_member_id,

    {{ nullif_trim("regexp_replace(trim(regexp_replace(coalesce(participant_member_display,''),'[[:space:]]+',' ')),'[[:cntrl:]]','')") }}
                                   as participant_member_display,

    participant_role_code::string   as participant_role_code,
    {{ nullif_trim("regexp_replace(trim(regexp_replace(coalesce(participant_role_display,''),'[[:space:]]+',' ')),'[[:cntrl:]]','')") }}
                                   as participant_role_display,
    participant_role_system         as participant_role_system,
    {{ nullif_trim("regexp_replace(trim(regexp_replace(coalesce(participant_role_text,''),'[[:space:]]+',' ')),'[[:cntrl:]]','')") }}
                                   as participant_role_text,

    {{ to_ts_safe('_INGESTED_TS') }} as src__ingested_ts
  from {{ source('BRONZE_FHIR','BRONZE_FHIR_CareTeam') }}
  {% if is_incremental() %}
    where {{ to_ts_safe('_INGESTED_TS') }} >
          (select coalesce(max(src__ingested_ts),'1900-01-01') from {{ this }})
  {% endif %}
),

/* -----------------------------------------------------------
   Normalize participant system to canonical URIs
----------------------------------------------------------- */
fhir as (
  select
    fb.*,
    case lower(coalesce(fb.participant_member_system_raw,''))
      when 'us-npi' then 'http://hl7.org/fhir/sid/us-npi'
      when 'synthea' then 'https://github.com/synthetichealth/synthea'
      when 'https://github.com/synthetichealth/synthea' then 'https://github.com/synthetichealth/synthea'
      else null
    end as participant_member_system
  from fhir_base fb
),

/* -----------------------------------------------------------
   Join person & encounter keys
----------------------------------------------------------- */
joined as (
  select
    f.*,
    px.person_sk,
    ex.encounter_sk
  from fhir f
  left join px
    on px.src_system     = f.src_system
   and px.src_patient_id = f.src_patient_id
  left join ex
    on ex.src_system       = f.src_system
   and ex.src_encounter_id = f.src_encounter_id
),

/* -----------------------------------------------------------
   Normalize managing organization → org_sk
----------------------------------------------------------- */
joined_org as (
  select
    j.*,
    ox.org_sk as managing_org_sk_norm
  from joined j
  left join {{ ref('org_xwalk') }} ox
    on ox.src_system = j.src_system
   and ox.src_org_id = j.managing_org_id_raw
),

/* -----------------------------------------------------------
   Normalize participant organization when member is an org
----------------------------------------------------------- */
joined_participant_org as (
  select
    jo.*,
    ox2.org_sk as participant_org_sk_norm
  from joined_org jo
  left join {{ ref('org_xwalk') }} ox2
    on ox2.src_system = jo.src_system
   and ox2.src_org_id = jo.participant_member_id
),

/* -----------------------------------------------------------
   Normalize provider when member is a provider (NPI or other)
----------------------------------------------------------- */
joined_prov as (
  select
    jpo.*,
    prx.provider_sk as provider_sk_norm
  from joined_participant_org jpo
  left join {{ ref('provider_xwalk') }} prx
    on prx.src_system      = jpo.src_system
   and prx.src_provider_id = jpo.participant_member_id
),

/* -----------------------------------------------------------
   Derive NPI system/value (for convenience)
----------------------------------------------------------- */
enriched as (
  select
    jp.*,
    case
      when participant_member_system = 'http://hl7.org/fhir/sid/us-npi'
        then participant_member_system
      else null
    end as npi_system,
    case
      when participant_member_system = 'http://hl7.org/fhir/sid/us-npi'
        then regexp_replace(coalesce(participant_member_id,''),'\\D','')
      else null
    end as npi_value
  from joined_prov jp
),

/* -----------------------------------------------------------
   Stable record key
----------------------------------------------------------- */
collapsed as (
  select
    {{ mkhash(["'CTEAM'", "src_system", "src_careteam_id", "COALESCE(participant_member_id,'')"]) }} as record_sk,
    *
  from enriched
)

select
  record_sk,
  person_sk,
  encounter_sk,

  -- normalized keys
  managing_org_sk_norm,
  participant_org_sk_norm,
  provider_sk_norm,

  -- source ids
  src_system,
  src_careteam_id,
  src_patient_id,
  src_encounter_id,

  -- careteam fields
  status,
  period_start_ts,
  period_end_ts,

  -- managing org (raw + display)
  managing_org_id_raw     as managing_org_id_value,
  managing_org_display,

  -- participant detail
  participant_count,
  participant_index,
  participant_member_system,
  participant_member_id,
  {{clean_name('participant_member_display')}} as participant_member_display,
  participant_role_code,
  participant_role_display,
  participant_role_system,
  participant_role_text,

  -- convenience NPI fields (only populated when participant is NPI)
  npi_system,
  npi_value,

  src__ingested_ts
from collapsed
{{ is_incremental_newer_ts('src__ingested_ts') }}
qualify row_number() over (
  partition by src_system, src_careteam_id, coalesce(participant_member_id,'')
  order by src__ingested_ts desc
) = 1
