{{ config(
  schema='SILVER_ID_MAPS',
  alias='ENCOUNTER_XWALK',
  materialized='incremental',
  incremental_strategy='merge',
  unique_key=['src_system','encounter_id'],
  on_schema_change='sync_all_columns'
) }}

with

/* ------------ Person key (patient → person) ------------ */
px as (
  select src_system, src_patient_id, person_sk
  from {{ ref('patient_xwalk') }}
),

/* ------------ CSV lookups (for display enrichment) ------------ */
csv_org as (
  select
    o.id::string as org_id,
    {{ nullif_trim(
      "upper(regexp_replace(trim(regexp_replace(coalesce(o.name,''),'\\s+',' ')),'[[:cntrl:]]',''))"
    ) }} as org_display
  from {{ source('BRONZE_CSV','BRONZE_CSV_ORGANIZATIONS') }} o
),
csv_prov as (
  select
    p.id::string as provider_id,
    {{ nullif_trim(
      "upper(regexp_replace(trim(regexp_replace(coalesce(p.name,''),'\\s+',' ')),'[[:cntrl:]]',''))"
    ) }} as provider_display,
    p.organization::string as org_id_fk
  from {{ source('BRONZE_CSV','BRONZE_CSV_PROVIDERS') }} p
),

/* ------------ FHIR ------------ */
fhir as (
  select
    'FHIR'                                         as src_system,
    e.encounter_id::string                         as encounter_id,
    e.patient_id::string                           as patient_id,

    {{ to_ts_safe('e.period_start_ts') }}          as start_ts,
    {{ to_ts_safe('e.period_end_ts') }}            as end_ts,

    e.class_code::string                           as encounter_class_code,
    {{ nullif_trim("upper(regexp_replace(coalesce(e.class_code,''),'\\s+',' '))") }}
                                                   as encounter_class_display,

    e.type_code::string                            as encounter_type_code,
    {{ nullif_trim(
      "upper(regexp_replace(trim(regexp_replace(coalesce(e.type_display,''),'\\s+',' ')),'[[:cntrl:]]',''))"
    ) }}                                           as encounter_type_display,
    e.type_system::string                          as encounter_type_system,

    e.service_provider_id::string                  as org_id,
    {{ nullif_trim(
      "upper(regexp_replace(trim(regexp_replace(coalesce(e.service_provider_display,''),'\\s+',' ')),'[[:cntrl:]]',''))"
    ) }}                                           as org_display,

    e.location_id::string                          as location_id,
    {{ nullif_trim(
      "upper(regexp_replace(trim(regexp_replace(coalesce(e.location_display,''),'\\s+',' ')),'[[:cntrl:]]',''))"
    ) }}                                           as location_display,

    e.participant_individual_id::string            as provider_id,
    {{ nullif_trim(
      "upper(regexp_replace(trim(regexp_replace(coalesce(e.participant_individual_display,''),'\\s+',' ')),'[[:cntrl:]]',''))"
    ) }}                                           as provider_display,

    {{ to_ts_safe('e._INGESTED_TS') }}             as src__ingested_ts
  from {{ source('BRONZE_FHIR','BRONZE_FHIR_Encounter') }} e
  {% if is_incremental() %}
    where {{ to_ts_safe('e._INGESTED_TS') }} >
          (select coalesce(max(src__ingested_ts),'1900-01-01') from {{ this }})
  {% endif %}
),

/* ------------ CSV ------------ */
csv_base as (
  select
    'CSV'                                          as src_system,
    c.id::string                                   as encounter_id,
    c.patient::string                              as patient_id,

    {{ to_date_safe('c.\"START\"') }}::timestamp_ntz as start_ts,
    {{ to_date_safe('c.\"STOP\"') }}::timestamp_ntz  as end_ts,

    c.encounterclass::string                       as encounter_class_code,
    {{ nullif_trim("upper(regexp_replace(coalesce(c.encounterclass,''),'\\s+',' '))") }}
                                                   as encounter_class_display,

    c.code::string                                 as encounter_type_code,
    {{ nullif_trim(
      "upper(regexp_replace(trim(regexp_replace(coalesce(c.description,''),'\\s+',' ')),'[[:cntrl:]]',''))"
    ) }}                                           as encounter_type_display,
    'http://snomed.info/sct'                       as encounter_type_system,

    c.organization::string                         as org_id,
    null::string                                   as org_display,

    null::string                                   as location_id,
    null::string                                   as location_display,

    c.provider::string                             as provider_id,
    null::string                                   as provider_display,

    {{ to_ts_safe('c._INGESTED_TS') }}             as src__ingested_ts
  from {{ source('BRONZE_CSV','BRONZE_CSV_ENCOUNTERS') }} c
  {% if is_incremental() %}
    where {{ to_ts_safe('c._INGESTED_TS') }} >
          (select coalesce(max(src__ingested_ts),'1900-01-01') from {{ this }})
  {% endif %}
),
csv as (
  select
    b.src_system,
    b.encounter_id,
    b.patient_id,
    b.start_ts,
    b.end_ts,
    b.encounter_class_code,
    b.encounter_class_display,
    b.encounter_type_code,
    b.encounter_type_display,
    b.encounter_type_system,
    b.org_id,
    coalesce(b.org_display, o.org_display)           as org_display,
    b.location_id,
    b.location_display,
    b.provider_id,
    coalesce(b.provider_display, p.provider_display) as provider_display,
    b.src__ingested_ts
  from csv_base b
  left join csv_org  o on o.org_id      = b.org_id
  left join csv_prov p on p.provider_id = b.provider_id
),

/* ------------ HL7 ------------ */
hl7 as (
  select
    'HL7'                                         as src_system,
    h.encounter_id::string                        as encounter_id,
    h.patient_id::string                          as patient_id,

    {{ to_ts_safe('h.admit_ts_tz') }}             as start_ts,
    {{ to_ts_safe('h.discharge_ts_tz') }}         as end_ts,

    h.class_code::string                          as encounter_class_code,
    case upper(coalesce(h.class_code,''))
      when 'I' then 'INPATIENT'
      when 'O' then 'OUTPATIENT'
      when 'E' then 'EMERGENCY'
      else upper(coalesce(h.class_code,'')) end   as encounter_class_display,

    null::string                                  as encounter_type_code,
    null::string                                  as encounter_type_display,
    null::string                                  as encounter_type_system,

    null::string                                  as org_id,
    {{ nullif_trim(
      "upper(regexp_replace(trim(regexp_replace(coalesce(h.loc_facility_text,''),'\\s+',' ')),'[[:cntrl:]]',''))"
    ) }}                                           as org_display,

    null::string                                   as location_id,
    {{ nullif_trim(
      "upper(regexp_replace(trim(regexp_replace(coalesce(h.loc_point_of_care || ' ' || coalesce(h.loc_room,'') || ' ' || coalesce(h.loc_bed,''),''),'\\s+',' ')),'[[:cntrl:]]',''))"
    ) }}                                           as location_display,

    h.attending_provider_id::string                as provider_id,
    {{ nullif_trim(
      "upper(regexp_replace(trim(regexp_replace(coalesce(h.attending_provider_name,''),'\\s+',' ')),'[[:cntrl:]]',''))"
    ) }}                                           as provider_display,

    {{ to_ts_safe('h._INGESTED_TS') }}             as src__ingested_ts
  from {{ source('BRONZE_HL7','BRONZE_HL7_ENCOUNTER') }} h
  {% if is_incremental() %}
    where {{ to_ts_safe('h._INGESTED_TS') }} >
          (select coalesce(max(src__ingested_ts),'1900-01-01') from {{ this }})
  {% endif %}
),

/* ------------ Union ------------ */
u as (
  select * from fhir
  union all
  select * from csv
  union all
  select * from hl7
),

/* ------------ Attach person key ------------ */
joined as (
  select
    u.*,
    px.person_sk,
    coalesce(px.person_sk::string, u.patient_id) as person_for_key
  from u
  left join px
    on px.src_system     = u.src_system
   and px.src_patient_id = u.patient_id
),

/* ------------ Deterministic encounter key ------------ */
collapsed as (
  select
    {{ encounter_key('encounter_id', 'start_ts', 'person_for_key') }} as encounter_sk,
    *
  from joined
),

/* ------------ Normalize org/provider via XWALKs ------------ */
org_x as (
  select
    src_system,
    src_org_id,
    org_sk,
    org_name
  from {{ ref('org_xwalk') }}
),
prov_x as (
  select
    src_system,
    src_provider_id,
    provider_sk,
    provider_name,
    npi_system,
    npi_value
  from {{ ref('provider_xwalk') }}
),

enriched as (
  select
    c.*,

    -- Org normalization
    ox.org_sk                                        as org_sk_norm,
    coalesce(c.org_display, ox.org_name)             as org_display_norm,

    -- Provider normalization + NPI
    pv.provider_sk                                   as provider_sk_norm,
    coalesce(c.provider_display, pv.provider_name)   as provider_display_norm,
    pv.npi_system,
    pv.npi_value

  from collapsed c
  left join org_x  ox
    on ox.src_system = c.src_system
   and ox.src_org_id = c.org_id
  left join prov_x pv
    on pv.src_system = c.src_system
   and pv.src_provider_id = c.provider_id
),

/* ------------ Helpers for BI ------------ */
final as (
  select
    enriched.*,
    cast(enriched.start_ts as date) as start_date,
    cast(enriched.end_ts   as date) as end_date,
    case when enriched.end_ts is null or enriched.end_ts >= current_timestamp() then 'Active' else 'Closed' end as encounter_status,
    to_number(datediff('minute', enriched.start_ts, coalesce(enriched.end_ts, current_timestamp()))) as duration_minutes
  from enriched
)

/* ------------ Final projection ------------ */
select
  encounter_sk,
  person_sk,
  src_system,
  encounter_id,
  patient_id,

  start_ts,
  end_ts,
  start_date,
  end_date,
  encounter_status,
  duration_minutes,

  encounter_class_code,
  encounter_class_display,
  encounter_type_code,
  encounter_type_display,
  encounter_type_system,

  org_id,
  org_sk_norm,
  coalesce(org_display_norm, 'Not available')      as org_display,      -- display-safe
  location_id,
  coalesce(location_display, 'Not available')      as location_display,  -- display-safe

  provider_id,
  provider_sk_norm,
  coalesce(provider_display_norm, 'Not available') as provider_display,  -- display-safe
  npi_system,
  npi_value,

  src__ingested_ts
from final
{{ is_incremental_newer_ts('src__ingested_ts') }}
qualify row_number() over (
  partition by src_system, encounter_id
  order by src__ingested_ts desc
) = 1
