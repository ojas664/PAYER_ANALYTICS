{{ config(
  schema='BRONZE_FHIR',
  alias='BRONZE_FHIR_Procedure',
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
  where resource_type = 'Procedure'
),

-- Normalize timestamps once; fall back to performedDateTime if present
ts as (
  select
    b.resource_id,
    b.r,
    coalesce(
      {{ try_ts('b.r:"performedPeriod":"start"::string') }},
      {{ try_ts('b.r:"performedDateTime"::string') }}
    ) as performed_start,
    coalesce(
      {{ try_ts('b.r:"performedPeriod":"end"::string') }},
      {{ try_ts('b.r:"performedDateTime"::string') }}
    ) as performed_end
  from base b
),

-- Procedure.code → first coding (code/system/display)
code0 as (
  select
    t.resource_id,
    c.value:code::string    as proc_code,
    c.value:system::string  as proc_system,
    c.value:display::string as proc_display,
    row_number() over (partition by t.resource_id order by c.index) as rn
  from ts t,
       lateral flatten(input => t.r:"code":"coding", outer => true) c
  qualify rn = 1
),

-- reasonReference → take first reference (if any)
reason0 as (
  select
    t.resource_id,
    rr.value:display::string   as reason_display,
    rr.value:reference::string as reason_reference_raw,
    row_number() over (partition by t.resource_id order by rr.index) as rn
  from ts t,
       lateral flatten(input => t.r:"reasonReference", outer => true) rr
  qualify rn = 1
)

select
  t.resource_id,
  {{ fhir_ref_to_id('t.r:"subject":"reference"::string') }}   as patient_id,
  {{ fhir_ref_to_id('t.r:"encounter":"reference"::string') }} as encounter_id,

  t.r:"status"::string                                        as status,

  -- Code (first coding) + text
  c.proc_code,
  c.proc_system,
  c.proc_display,
  t.r:"code":"text"::string                                   as code_text,

  -- Performed period / datetime
  t.performed_start,
  t.performed_end,

  -- Location
  t.r:"location":"display"::string                            as location_display,
  {{ fhir_ref_to_id('t.r:"location":"reference"::string') }}  as location_id,

  -- Reason (first reference)
  r.reason_display,
  {{ fhir_ref_to_id('r.reason_reference_raw') }}              as reason_reference_id,

  -- Optional meta
  t.r:"meta":"profile"[0]::string                             as meta_profile_1,
  t.r:"resourceType"::string                                  as resource_type,

  current_timestamp()                                         as _INGESTED_TS

from ts t
left join code0  c on c.resource_id = t.resource_id
left join reason0 r on r.resource_id = t.resource_id

{% if is_incremental() %}
where t.resource_id not in (select resource_id from {{ this }})
{% endif %}
