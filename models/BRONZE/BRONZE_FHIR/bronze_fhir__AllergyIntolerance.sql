{{ config(
  schema='BRONZE_FHIR',
  alias='BRONZE_FHIR_AllergyIntolerance',
  materialized='incremental',
  unique_key='RESOURCE_ID',
  incremental_strategy='merge',
  on_schema_change='append_new_columns'
) }}

with base as (
  select
    resource_id,
    raw_resource:"resource" as r
  from {{ ref('fhir_raw_entry') }}
  where resource_type = 'AllergyIntolerance'
),

-- Parse timestamps
ts as (
  select
    b.resource_id,
    b.r,
    {{ try_ts('b.r:"recordedDate"::string') }}   as recorded_ts,
    {{ try_ts('b.r:"lastOccurrence"::string') }} as last_occurrence_ts
  from base b
),

-- Primary allergy code: first coding
code0 as (
  select
    t.resource_id,
    cc.value:code::string    as code,
    cc.value:system::string  as system,
    cc.value:display::string as display,
    row_number() over (partition by t.resource_id order by cc.index) as rn
  from ts t,
       lateral flatten(input => t.r:"code":"coding") cc
  qualify rn = 1
),

-- First 'category' entry (AllergyIntolerance.category is an array of strings)
cat0 as (
  select
    t.resource_id,
    cat.value::string as category,
    row_number() over (partition by t.resource_id order by cat.index) as rn
  from ts t,
       lateral flatten(input => t.r:"category") cat
  qualify rn = 1
),

-- Reactions: pick first manifestation's first coding per reaction index
rx_prep as (
  select
    t.resource_id,
    rx.index                                  as rx_idx,
    rx.value:severity::string                 as severity,
    cod.value:code::string                    as rx_code,
    cod.value:display::string                 as rx_display,
    cod.value:system::string                  as rx_system,
    man.value:"text"::string                  as rx_text,
    row_number() over (
      partition by t.resource_id, rx.index
      order by man.index, cod.index
    ) as rn
  from ts t,
       lateral flatten(input => t.r:"reaction",       outer => true) rx,
       lateral flatten(input => rx.value:"manifestation", outer => true) man,
       lateral flatten(input => man.value:"coding",    outer => true) cod
),

rx_first as (
  select *
  from rx_prep
  where rn = 1
),

-- Pivot reactions 0..7 => columns 1..8
rx_wide as (
  select
    resource_id,

    max(case when rx_idx = 0 then rx_code   end) as REACTION1,
    max(case when rx_idx = 0 then rx_display end) as DESCRIPTION1,
    max(case when rx_idx = 0 then rx_system end) as REACTION1_SYSTEM,
    max(case when rx_idx = 0 then rx_text   end) as REACTION1_TEXT,
    max(case when rx_idx = 0 then severity  end) as SEVERITY1,

    max(case when rx_idx = 1 then rx_code   end) as REACTION2,
    max(case when rx_idx = 1 then rx_display end) as DESCRIPTION2,
    max(case when rx_idx = 1 then rx_system end) as REACTION2_SYSTEM,
    max(case when rx_idx = 1 then rx_text   end) as REACTION2_TEXT,
    max(case when rx_idx = 1 then severity  end) as SEVERITY2,

    max(case when rx_idx = 2 then rx_code   end) as REACTION3,
    max(case when rx_idx = 2 then rx_display end) as DESCRIPTION3,
    max(case when rx_idx = 2 then rx_system end) as REACTION3_SYSTEM,
    max(case when rx_idx = 2 then rx_text   end) as REACTION3_TEXT,
    max(case when rx_idx = 2 then severity  end) as SEVERITY3

  from rx_first
  group by resource_id
)

select
  /* IDs */
  t.resource_id                                                     as RESOURCE_ID,
  t.r:"patient":"reference"::string                                 as PATIENT_REFERENCE,
  {{ fhir_ref_to_id('t.r:"patient":"reference"::string') }}         as PATIENT,

  /* Dates */
  to_varchar(t.recorded_ts,        'DD-MM-YYYY')                    as "START",
  to_varchar(t.last_occurrence_ts, 'DD-MM-YYYY')                    as "STOP",

  /* Headline code */
  c.code                                                            as CODE,
  c.system                                                          as SYSTEM,
  c.display                                                         as DESCRIPTION,
  t.r:"code":"text"::string                                         as CODE_TEXT,

  /* Type & Category */
  t.r:"type"::string                                                as "TYPE",
  k.category                                                        as "CATEGORY",

  /* Statuses */
  t.r:"clinicalStatus":"coding"[0]:"code"::string                   as CLINICAL_STATUS_CODE,
  t.r:"clinicalStatus":"coding"[0]:"system"::string                 as CLINICAL_STATUS_SYSTEM,
  t.r:"verificationStatus":"coding"[0]:"code"::string               as VERIFICATION_STATUS_CODE,
  t.r:"verificationStatus":"coding"[0]:"system"::string             as VERIFICATION_STATUS_SYSTEM,

  /* Criticality */
  t.r:"criticality"::string                                         as CRITICALITY,

  /* Reactions (up to 8) */
  rx.REACTION1,  rx.DESCRIPTION1,  rx.REACTION1_SYSTEM,  rx.REACTION1_TEXT,  rx.SEVERITY1,
  rx.REACTION2,  rx.DESCRIPTION2,  rx.REACTION2_SYSTEM,  rx.REACTION2_TEXT,  rx.SEVERITY2,
  rx.REACTION3,  rx.DESCRIPTION3,  rx.REACTION3_SYSTEM,  rx.REACTION3_TEXT,  rx.SEVERITY3,


  /* Meta */
  t.r:"meta":"profile"[0]::string                                   as META_PROFILE_1,
  t.r:"resourceType"::string                                        as RESOURCE_TYPE,

  current_timestamp()                                               as _INGESTED_TS

from ts t
left join code0   c  on c.resource_id = t.resource_id
left join cat0    k  on k.resource_id = t.resource_id
left join rx_wide rx on rx.resource_id = t.resource_id

{% if is_incremental() %}
where t.resource_id not in (select RESOURCE_ID from {{ this }})
{% endif %}
