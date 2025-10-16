{{ config(
  schema='SILVER_ID_MAPS',
  alias='PROVIDER_XWALK',
  materialized='incremental',
  incremental_strategy='merge',
  unique_key=['src_system','src_provider_id'],
  on_schema_change='sync_all_columns'
) }}

-- 1) RAW SOURCES
with hl7 as (
  select
    'HL7' as src_system,
    provider_id::string as src_provider_id,
    {{ nullif_trim("coalesce(provider_name, trim(concat_ws(' ', provider_family, provider_given)))") }} as provider_name_raw,
    cast(null as string) as npi_system_raw,
    cast(null as string) as npi_value_raw,
    {{ to_ts_safe('LOAD_TS') }} as src__ingested_ts
  from {{ source('BRONZE_HL7','BRONZE_HL7_PROVIDER') }}
),
csvp as (
  select
    'CSV' as src_system,
    id::string as src_provider_id,
    name as provider_name_raw,
    cast(null as string) as npi_system_raw,
    cast(null as string) as npi_value_raw,
    {{ to_ts_safe('_INGESTED_TS') }} as src__ingested_ts
  from {{ source('BRONZE_CSV','BRONZE_CSV_PROVIDERS') }}
),
fhir_careteam as (
  select
    'FHIR' as src_system,
    split_part(participant_member_id, '|', 2)::string as src_provider_id,
    participant_member_display as provider_name_raw,
    split_part(participant_member_id, '|', 1)         as npi_system_raw,
    split_part(participant_member_id, '|', 2)         as npi_value_raw,
    {{ to_ts_safe('_INGESTED_TS') }}                  as src__ingested_ts
  from {{ source('BRONZE_FHIR','BRONZE_FHIR_CareTeam') }}
  where participant_member_id ilike 'us-npi|%'
),
fhir_encounter as (
  select
    'FHIR' as src_system,
    split_part(participant_individual_id, '|', 2)::string as src_provider_id,
    participant_individual_display as provider_name_raw,
    split_part(participant_individual_id, '|', 1)         as npi_system_raw,
    split_part(participant_individual_id, '|', 2)         as npi_value_raw,
    {{ to_ts_safe('_INGESTED_TS') }}                      as src__ingested_ts
  from {{ source('BRONZE_FHIR','BRONZE_FHIR_Encounter') }}
  where participant_individual_id ilike 'us-npi|%'
),
fhir_diagrep as (
  select
    'FHIR' as src_system,
    split_part(performer_id, '|', 2)::string as src_provider_id,
    performer_display as provider_name_raw,
    split_part(performer_id, '|', 1)         as npi_system_raw,
    split_part(performer_id, '|', 2)         as npi_value_raw,
    {{ to_ts_safe('_INGESTED_TS') }}         as src__ingested_ts
  from {{ source('BRONZE_FHIR','BRONZE_FHIR_DiagnosticReport') }}
  where performer_id ilike 'us-npi|%'
),
u as (
  select * from hl7
  union all select * from csvp
  union all select * from fhir_careteam
  union all select * from fhir_encounter
  union all select * from fhir_diagrep
),

-- 2a) CLEANUP (normalize names, strip NPI to digits)
clean1 as (
  select
    src_system,
    src_provider_id,
    {{ nullif_trim( clean_name('provider_name_raw') ) }} as provider_name,
    {{ nullif_trim("regexp_replace(coalesce(npi_value_raw,''),'\\D','')") }} as npi_value_digits,
    lower(coalesce(npi_system_raw,'')) as npi_system_raw_lc,
    src__ingested_ts
  from u
),

-- 2b) VALIDATE NPI (keep only 10-digit values) + standardize system URI
clean as (
  select
    src_system,
    src_provider_id,
    provider_name,
    case
      when npi_value_digits is not null and length(npi_value_digits)=10
        then 'http://hl7.org/fhir/sid/us-npi'
      else null
    end as npi_system,
    case
      when npi_value_digits is not null and length(npi_value_digits)=10
        then npi_value_digits
      else null
    end as npi_value,
    src__ingested_ts
  from clean1
),

-- 2c) APPLY "NOT AVAILABLE" when both npi_value and name are null
labeled as (
  select
    src_system,
    src_provider_id,
    case
      when npi_value is null and provider_name is null then 'NOT AVAILABLE'
      else provider_name
    end as provider_name_final,
    npi_system,
    npi_value,
    src__ingested_ts
  from clean
),

collapsed as (
  select
    {{ mkhash(["'PROVIDER'", "src_system", "src_provider_id"]) }} as provider_sk,
    src_system,
    src_provider_id,
    provider_name_final as provider_name,
    npi_system,
    npi_value,
    src__ingested_ts
  from labeled
)

-- 3) FINAL + DEDUPE
select
  provider_sk,
  src_system,
  src_provider_id,

  -- if provider_name is null → "Not available"
  coalesce(provider_name, 'Not available') as provider_name,

  
  coalesce(npi_system, 'Not available') as npi_system,
  -- if npi_value is null → "Not available"
  coalesce(npi_value, 'Not available') as npi_value,

  src__ingested_ts
from collapsed
{{ is_incremental_newer_ts('src__ingested_ts') }}
qualify row_number() over (
  partition by src_system, src_provider_id
  order by src__ingested_ts desc
) = 1