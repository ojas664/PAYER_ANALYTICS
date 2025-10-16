{{ config(
  schema='SILVER_ID_MAPS',
  alias='ORG_XWALK',
  materialized='incremental',
  incremental_strategy='merge',
  unique_key=['src_system','src_org_id'],
  on_schema_change='sync_all_columns'
) }}

-- =========================
-- RAW SOURCES
-- =========================
with csv_org as (
  select
    'CSV' as src_system,
    id::string                       as src_org_id,
    name                             as org_name_raw,
    {{ to_ts_safe('_INGESTED_TS') }} as src__ingested_ts
  from {{ source('BRONZE_CSV','BRONZE_CSV_ORGANIZATIONS') }}
),
fhir_enc as (
  select
    'FHIR' as src_system,
    service_provider_id::string      as src_org_id,
    service_provider_display         as org_name_raw,
    {{ to_ts_safe('_INGESTED_TS') }} as src__ingested_ts
  from {{ source('BRONZE_FHIR','BRONZE_FHIR_Encounter') }}
  where service_provider_id is not null
),
fhir_ct as (
  select
    'FHIR' as src_system,
    managing_org_id::string          as src_org_id,
    managing_org_display             as org_name_raw,
    {{ to_ts_safe('_INGESTED_TS') }} as src__ingested_ts
  from {{ source('BRONZE_FHIR','BRONZE_FHIR_CareTeam') }}
  where managing_org_id is not null
),
fhir_docref as (
  select
    'FHIR' as src_system,
    custodian_id::string             as src_org_id,
    custodian_display                as org_name_raw,
    {{ to_ts_safe('_INGESTED_TS') }} as src__ingested_ts
  from {{ source('BRONZE_FHIR','BRONZE_FHIR_DocumentReference') }}
  where custodian_id is not null
),
fhir_imaging as (
  select
    'FHIR' as src_system,
    location_id::string              as src_org_id,
    location_display                 as org_name_raw,
    {{ to_ts_safe('_INGESTED_TS') }} as src__ingested_ts
  from {{ source('BRONZE_FHIR','BRONZE_FHIR_ImagingStudy') }}
  where location_id is not null
),

u as (
  select * from csv_org
  union all select * from fhir_enc
  union all select * from fhir_ct
  union all select * from fhir_docref
  union all select * from fhir_imaging
),

-- =========================
-- CLEANUP + NORMALIZATION
-- =========================
clean as (
  select
    src_system,

    -- strip control chars from id
    {{ nullif_trim("regexp_replace(coalesce(src_org_id,''),'[[:cntrl:]]','')") }} as src_org_id,

    -- split known "system|value" identifiers
    case
      when src_org_id like '%|%' then nullif(trim(split_part(src_org_id,'|',1)),'')
      else null
    end as org_id_system_raw,
    case
      when src_org_id like '%|%' then nullif(trim(split_part(src_org_id,'|',2)),'')
      else nullif(trim(src_org_id),'')
    end as org_id_value_raw,

    -- tidy display name
    {{ nullif_trim( clean_org_name('org_name_raw') ) }} as org_name,

    src__ingested_ts
  from u
),

norm as (
  select
    src_system,
    src_org_id,

    -- canonicalize systems we know about
    case
      when lower(org_id_system_raw) in ('synthea','https://github.com/synthetichealth/synthea')
        then 'https://github.com/synthetichealth/synthea'
      when lower(org_id_system_raw) = 'us-npi'
        then 'http://hl7.org/fhir/sid/us-npi'
      else org_id_system_raw
    end as org_id_system,

    {{ nullif_trim('org_id_value_raw') }} as org_id_value,

    org_name,
    src__ingested_ts
  from clean
),

-- =========================
-- KEYING STRATEGY
-- Prefer stable (system,value) when present; else fallback to (src_system, src_org_id)
-- =========================
keyed as (
  select
    case
      when org_id_system is not null and org_id_value is not null
        then {{ mkhash(["'ORG'", "org_id_system", "org_id_value"]) }}
      else {{ mkhash(["'ORG'", "src_system", "src_org_id"]) }}
    end as org_sk,

    src_system,
    src_org_id,
    org_id_system,
    org_id_value,

    -- final display-safe name
    coalesce(org_name, 'Not available') as org_name,

    src__ingested_ts
  from norm
)

-- =========================
-- FINAL
-- =========================
select
  org_sk,
  src_system,
  src_org_id,
  org_id_system,
  org_id_value,
  org_name,
  src__ingested_ts
from keyed
{{ is_incremental_newer_ts('src__ingested_ts') }}
qualify row_number() over (
  partition by src_system, src_org_id
  order by src__ingested_ts desc
) = 1
