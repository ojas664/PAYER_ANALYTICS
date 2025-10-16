{{ config(
  schema='SILVER_CLINICAL',
  alias='ALLERGY',
  materialized='incremental',
  incremental_strategy='merge',
  unique_key=['record_sk'],
  on_schema_change='sync_all_columns'
) }}

-- Person key (patient → person)
with px as (
  select src_system, src_patient_id, person_sk
  from {{ ref('patient_xwalk') }}
),

/* --------------------------
   1) System normalizer table
   -------------------------- */
sysnorm as (
  select column1::string as k, column2::string as v
  from values
    ('HTTP://SNOMED.INFO/SCT', 'http://snomed.info/sct'),
    ('SNOMED',                'http://snomed.info/sct'),
    ('UNKNOWN',               'Unknown')
),

/* --------------------------
   2) FHIR AllergyIntolerance
   -------------------------- */
fhir_raw as (
  select
    'FHIR'                         as src_system,
    resource_id::string            as src_allergy_id,
    patient::string                as src_patient_id,

    type                           as allergy_type,
    category                       as category,
    clinical_status_code,
    clinical_status_system,
    verification_status_code,
    verification_status_system,
    criticality,

    code::string                   as code,
    system::string                 as code_system_raw,
    {{ nullif_trim("regexp_replace(trim(regexp_replace(coalesce(description,''),'\\s+',' ')),'[[:cntrl:]]','')") }} as code_display,
    {{ nullif_trim("regexp_replace(trim(regexp_replace(coalesce(code_text,''),'\\s+',' ')),'[[:cntrl:]]','')") }}     as code_text,

    {{ to_ts_safe('"START"') }}    as start_ts,
    {{ to_ts_safe('"STOP"')  }}    as end_ts,

    reaction1                      as reaction1_code,
    {{ nullif_trim("regexp_replace(trim(regexp_replace(coalesce(description1,''),'\\s+',' ')),'[[:cntrl:]]','')") }} as reaction1_display,
    reaction1_system               as reaction1_system,
    {{ nullif_trim("regexp_replace(trim(regexp_replace(coalesce(reaction1_text,''),'\\s+',' ')),'[[:cntrl:]]','')") }} as reaction1_text,
    severity1                      as reaction1_severity,

    reaction2                      as reaction2_code,
    {{ nullif_trim("regexp_replace(trim(regexp_replace(coalesce(description2,''),'\\s+',' ')),'[[:cntrl:]]','')") }} as reaction2_display,
    reaction2_system               as reaction2_system,
    {{ nullif_trim("regexp_replace(trim(regexp_replace(coalesce(reaction2_text,''),'\\s+',' ')),'[[:cntrl:]]','')") }} as reaction2_text,
    severity2                      as reaction2_severity,

    reaction3                      as reaction3_code,
    {{ nullif_trim("regexp_replace(trim(regexp_replace(coalesce(description3,''),'\\s+',' ')),'[[:cntrl:]]','')") }} as reaction3_display,
    reaction3_system               as reaction3_system,
    {{ nullif_trim("regexp_replace(trim(regexp_replace(coalesce(reaction3_text,''),'\\s+',' ')),'[[:cntrl:]]','')") }} as reaction3_text,
    severity3                      as reaction3_severity,

    {{ to_ts_safe('_INGESTED_TS') }} as src__ingested_ts
  from {{ source('BRONZE_FHIR','BRONZE_FHIR_AllergyIntolerance') }}
  {% if is_incremental() %}
    where {{ to_ts_safe('_INGESTED_TS') }} >
          (select coalesce(max(src__ingested_ts),'1900-01-01') from {{ this }})
  {% endif %}
),
fhir as (
  select
    fhir_raw.src_system,
    fhir_raw.src_allergy_id,
    fhir_raw.src_patient_id,
    fhir_raw.allergy_type,
    fhir_raw.category,
    fhir_raw.clinical_status_code,
    fhir_raw.clinical_status_system,
    fhir_raw.verification_status_code,
    fhir_raw.verification_status_system,
    fhir_raw.criticality,
    fhir_raw.code,
    /* normalize code system via LEFT JOIN instead of scalar subquery */
    coalesce(s.v, case
      when upper(coalesce(fhir_raw.code_system_raw,'')) in ('UNKNOWN','') then 'Unknown'
      else fhir_raw.code_system_raw
    end) as code_system,
    fhir_raw.code_display,
    fhir_raw.code_text,
    fhir_raw.start_ts,
    fhir_raw.end_ts,
    fhir_raw.reaction1_code,
    fhir_raw.reaction1_display,
    fhir_raw.reaction1_system,
    fhir_raw.reaction1_text,
    fhir_raw.reaction1_severity,
    fhir_raw.reaction2_code,
    fhir_raw.reaction2_display,
    fhir_raw.reaction2_system,
    fhir_raw.reaction2_text,
    fhir_raw.reaction2_severity,
    fhir_raw.reaction3_code,
    fhir_raw.reaction3_display,
    fhir_raw.reaction3_system,
    fhir_raw.reaction3_text,
    fhir_raw.reaction3_severity,
    fhir_raw.src__ingested_ts
  from fhir_raw
  left join sysnorm s
    on s.k = upper(coalesce(fhir_raw.code_system_raw,''))
),

/* --------------------------
   3) CSV Allergies
   -------------------------- */
csv_raw as (
  select
    'CSV'                         as src_system,
    {{ mkhash(["'CSV'","patient::string","encounter::string","code::string","to_varchar(" ~ to_date_safe('"START"') ~ ")"]) }} as src_allergy_id,
    patient::string              as src_patient_id,

    type                         as allergy_type,
    category                     as category,

    null::string                 as clinical_status_code,
    null::string                 as clinical_status_system,
    null::string                 as verification_status_code,
    null::string                 as verification_status_system,
    null::string                 as criticality,

    code::string                 as code,
    system::string               as code_system_raw,
    {{ nullif_trim("regexp_replace(trim(regexp_replace(coalesce(description,''),'\\s+',' ')),'[[:cntrl:]]','')") }} as code_display,
    null::string                 as code_text,

    {{ to_ts_safe('"START"') }}  as start_ts,
    {{ to_ts_safe('"STOP"')  }}  as end_ts,

    reaction1                    as reaction1_code,
    {{ nullif_trim("regexp_replace(trim(regexp_replace(coalesce(description1,''),'\\s+',' ')),'[[:cntrl:]]','')") }} as reaction1_display,
    null::string                 as reaction1_system,
    null::string                 as reaction1_text,
    severity1                    as reaction1_severity,

    reaction2                    as reaction2_code,
    {{ nullif_trim("regexp_replace(trim(regexp_replace(coalesce(description2,''),'\\s+',' ')),'[[:cntrl:]]','')") }} as reaction2_display,
    null::string                 as reaction2_system,
    null::string                 as reaction2_text,
    severity2                    as reaction2_severity,

    null::string                 as reaction3_code,
    null::string                 as reaction3_display,
    null::string                 as reaction3_system,
    null::string                 as reaction3_text,
    null::string                 as reaction3_severity,

    {{ to_ts_safe('_INGESTED_TS') }} as src__ingested_ts
  from {{ source('BRONZE_CSV','BRONZE_CSV_ALLERGIES') }}
  {% if is_incremental() %}
    where {{ to_ts_safe('_INGESTED_TS') }} >
          (select coalesce(max(src__ingested_ts),'1900-01-01') from {{ this }})
  {% endif %}
),
csv as (
  select
    c.src_system,
    c.src_allergy_id,
    c.src_patient_id,
    c.allergy_type,
    c.category,
    c.clinical_status_code,
    c.clinical_status_system,
    c.verification_status_code,
    c.verification_status_system,
    c.criticality,
    c.code,
    /* normalize via LEFT JOIN; default to SNOMED if system is 'Unknown' */
    coalesce(s.v, case
      when upper(coalesce(c.code_system_raw,'')) in ('UNKNOWN','') then 'http://snomed.info/sct'
      else c.code_system_raw
    end) as code_system,
    c.code_display,
    c.code_text,
    c.start_ts,
    c.end_ts,
    c.reaction1_code,
    c.reaction1_display,
    c.reaction1_system,
    c.reaction1_text,
    c.reaction1_severity,
    c.reaction2_code,
    c.reaction2_display,
    c.reaction2_system,
    c.reaction2_text,
    c.reaction2_severity,
    c.reaction3_code,
    c.reaction3_display,
    c.reaction3_system,
    c.reaction3_text,
    c.reaction3_severity,
    c.src__ingested_ts
  from csv_raw c
  left join sysnorm s
    on s.k = upper(coalesce(c.code_system_raw,''))
),

/* --------------------------
   4) HL7 Allergies
   -------------------------- */
hl7_raw as (
  select
    'HL7'                        as src_system,
    allergy_id::string           as src_allergy_id,
    patient_id::string           as src_patient_id,

    null::string                 as allergy_type,
    null::string                 as category,
    null::string                 as clinical_status_code,
    null::string                 as clinical_status_system,
    null::string                 as verification_status_code,
    null::string                 as verification_status_system,
    null::string                 as criticality,

    allergen_code::string        as code,
    null::string                 as code_system_raw,
    {{ nullif_trim("regexp_replace(trim(regexp_replace(coalesce(allergen_text,''),'\\s+',' ')),'[[:cntrl:]]','')") }} as code_display,
    null::string                 as code_text,

    null::timestamp_ntz          as start_ts,
    null::timestamp_ntz          as end_ts,

    null::string                 as reaction1_code,
    {{ nullif_trim("regexp_replace(trim(regexp_replace(coalesce(reaction,''),'\\s+',' ')),'[[:cntrl:]]','')") }} as reaction1_display,
    null::string                 as reaction1_system,
    null::string                 as reaction1_text,
    severity                     as reaction1_severity,

    null::string                 as reaction2_code,
    null::string                 as reaction2_display,
    null::string                 as reaction2_system,
    null::string                 as reaction2_text,
    null::string                 as reaction2_severity,

    null::string                 as reaction3_code,
    null::string                 as reaction3_display,
    null::string                 as reaction3_system,
    null::string                 as reaction3_text,
    null::string                 as reaction3_severity,

    {{ to_ts_safe('LOAD_TS') }}  as src__ingested_ts
  from {{ source('BRONZE_HL7','BRONZE_HL7_ALLERGY') }}
  {% if is_incremental() %}
    where {{ to_ts_safe('LOAD_TS') }} >
          (select coalesce(max(src__ingested_ts),'1900-01-01') from {{ this }})
  {% endif %}
),
hl7 as (
  select
    h.src_system,
    h.src_allergy_id,
    h.src_patient_id,
    h.allergy_type,
    h.category,
    h.clinical_status_code,
    h.clinical_status_system,
    h.verification_status_code,
    h.verification_status_system,
    h.criticality,
    h.code,
    /* HL7 usually doesn’t carry a system; default to Unknown */
    coalesce(s.v, 'Unknown') as code_system,
    h.code_display,
    h.code_text,
    h.start_ts,
    h.end_ts,
    h.reaction1_code,
    h.reaction1_display,
    h.reaction1_system,
    h.reaction1_text,
    h.reaction1_severity,
    h.reaction2_code,
    h.reaction2_display,
    h.reaction2_system,
    h.reaction2_text,
    h.reaction2_severity,
    h.reaction3_code,
    h.reaction3_display,
    h.reaction3_system,
    h.reaction3_text,
    h.reaction3_severity,
    h.src__ingested_ts
  from hl7_raw h
  left join sysnorm s
    on s.k = upper(coalesce(h.code_system_raw,'UNKNOWN'))
),

/* --------------------------
   5) Union branches
   -------------------------- */
u as (
  select * from fhir
  union all
  select * from csv
  union all
  select * from hl7
),

/* --------------------------
   6) Attach person key
   -------------------------- */
joined as (
  select u.*, px.person_sk
  from u
  left join px
    on px.src_system     = u.src_system
   and px.src_patient_id = u.src_patient_id
),

/* --------------------------
   7) Deterministic record key
   -------------------------- */
collapsed as (
  select
    {{ mkhash(["'ALGY'", "src_system", "src_allergy_id"]) }} as record_sk,
    *
  from joined
)

/* --------------------------
   8) Final
   -------------------------- */
select
  record_sk,
  person_sk,
  src_system,
  src_allergy_id,
  src_patient_id,
  allergy_type, category,
  clinical_status_code, clinical_status_system,
  verification_status_code, verification_status_system,
  criticality,
  code, code_system, code_display, code_text,
  start_ts, end_ts,
  reaction1_code, reaction1_display, reaction1_system, reaction1_text, reaction1_severity,
  reaction2_code, reaction2_display, reaction2_system, reaction2_text, reaction2_severity,
  reaction3_code, reaction3_display, reaction3_system, reaction3_text, reaction3_severity,
  src__ingested_ts
from collapsed
{{ is_incremental_newer_ts('src__ingested_ts') }}
qualify row_number() over (
  partition by src_system, src_allergy_id
  order by src__ingested_ts desc
) = 1
