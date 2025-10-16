{{ config(
  schema='BRONZE_FHIR',
  alias='BRONZE_FHIR_Condition',
  materialized='incremental',
  unique_key='resource_id',
  incremental_strategy='merge',
  on_schema_change='append_new_columns'
) }}

with base as (
  select
    resource_id,
    raw_resource:"resource" as r
  from {{ ref('fhir_raw_entry') }}
  where resource_type = 'Condition'
),

-- Parse timestamps once
ts as (
  select
    b.resource_id,
    b.r,
    {{ try_ts('b.r:"onsetDateTime"::string') }}        as onset_ts,
    {{ try_ts('b.r:"recordedDate"::string') }}         as recorded_ts,
    {{ try_ts('b.r:"abatementDateTime"::string') }}    as abatement_ts
  from base b
),

-- Condition.code: first coding (code/system/display)
code0 as (
  select
    t.resource_id,
    cc.value:code::string    as code,
    cc.value:system::string  as system,
    cc.value:display::string as display,
    row_number() over (partition by t.resource_id order by cc.index) as rn
  from ts t,
       lateral flatten(input => t.r:"code":"coding", outer => true) cc
  qualify rn = 1
),

-- Category: first CodeableConcept's first coding
cat0 as (
  select
    t.resource_id,
    cat_coding.value:code::string    as category_code,
    cat_coding.value:system::string  as category_system,
    cat_coding.value:display::string as category_display,
    row_number() over (partition by t.resource_id order by cat.index, cat_coding.index) as rn
  from ts t,
       lateral flatten(input => t.r:"category", outer => true) cat,
       lateral flatten(input => cat.value:"coding", outer => true) cat_coding
  qualify rn = 1
)

select
  /* IDs */
  t.resource_id,
  {{ fhir_ref_to_id('t.r:"subject":"reference"::string') }}   as patient_id,
  {{ fhir_ref_to_id('t.r:"encounter":"reference"::string') }} as encounter_id,

  /* Statuses */
  t.r:"clinicalStatus":"coding"[0]:"code"::string   as clinical_status_code,
  t.r:"clinicalStatus":"coding"[0]:"system"::string as clinical_status_system,
  t.r:"verificationStatus":"coding"[0]:"code"::string   as verification_status_code,
  t.r:"verificationStatus":"coding"[0]:"system"::string as verification_status_system,

  /* Category (first coding) */
  k.category_code,
  k.category_system,
  k.category_display,

  /* Condition code (first coding + text) */
  c.code                         as condition_code,
  c.system                       as condition_system,
  c.display                      as condition_display,
  t.r:"code":"text"::string      as code_text,

  /* Dates */
  t.onset_ts,
  t.recorded_ts,
  t.abatement_ts,

  /* Optional meta */
  t.r:"meta":"profile"[0]::string as meta_profile_1,
  t.r:"resourceType"::string      as resource_type,

  current_timestamp()             as _INGESTED_TS

from ts t
left join code0 c on c.resource_id = t.resource_id
left join cat0  k on k.resource_id = t.resource_id

{% if is_incremental() %}
where t.resource_id not in (select resource_id from {{ this }})
{% endif %}
