{{ config(
  schema='BRONZE_FHIR',
  alias='BRONZE_FHIR_MedicationAdministration',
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
  where resource_type = 'MedicationAdministration'
),

-- Normalize effective time: support both effectiveDateTime and effectivePeriod
ts as (
  select
    b.resource_id,
    b.r,
    coalesce(
      {{ try_ts('b.r:"effectiveDateTime"::string') }},
      {{ try_ts('b.r:"effectivePeriod":"start"::string') }}
    ) as effective_start,
    coalesce(
      {{ try_ts('b.r:"effectivePeriod":"end"::string') }},
      {{ try_ts('b.r:"effectiveDateTime"::string') }}
    ) as effective_end
  from base b
),

-- medicationCodeableConcept → first coding (code/system/display)
med_code0 as (
  select
    t.resource_id,
    c.value:code::string    as rx_code,
    c.value:system::string  as rx_system,
    c.value:display::string as rx_display,
    row_number() over (partition by t.resource_id order by c.index) as rn
  from ts t,
       lateral flatten(input => t.r:"medicationCodeableConcept":"coding", outer => true) c
  qualify rn = 1
),

-- reasonReference → first reference (if any)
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

  -- Keys
  {{ fhir_ref_to_id('t.r:"subject":"reference"::string') }}    as patient_id,
  {{ fhir_ref_to_id('t.r:"context":"reference"::string') }}    as encounter_id,

  -- Status
  t.r:"status"::string                                         as status,

  -- Medication (first coding) + text
  m.rx_code                                                    as medication_code,
  m.rx_system                                                  as medication_system,
  m.rx_display                                                 as medication_display,
  t.r:"medicationCodeableConcept":"text"::string               as medication_text,

  -- Effective
  t.effective_start,
  t.effective_end,

  -- Reason (first reference)
  r.reason_display,
  {{ fhir_ref_to_id('r.reason_reference_raw') }}               as reason_reference_id,

  -- Optional meta / type
  t.r:"meta":"profile"[0]::string                              as meta_profile_1,
  t.r:"resourceType"::string                                   as resource_type,

  current_timestamp()                                          as _INGESTED_TS

from ts t
left join med_code0 m on m.resource_id = t.resource_id
left join reason0  r on r.resource_id = t.resource_id

{% if is_incremental() %}
where t.resource_id not in (select resource_id from {{ this }})
{% endif %}
