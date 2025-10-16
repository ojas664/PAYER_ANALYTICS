{{ config(
  schema='BRONZE_FHIR',
  alias='BRONZE_FHIR_Medication',
  materialized='incremental',
  unique_key='ROW_ID',
  incremental_strategy='merge',
  on_schema_change='append_new_columns'
) }}

-- MedicationRequest backbone
with mr as (
  select
    resource_id,
    raw_resource:"resource" as r
  from {{ ref('fhir_raw_entry') }}
  where resource_type = 'MedicationRequest'
),

-- Normalize keys & core timestamps
mr_keys as (
  select
    m.resource_id,
    m.r,
    {{ fhir_ref_to_id('m.r:"subject":"reference"::string') }}   as patient_id,
    {{ fhir_ref_to_id('m.r:"encounter":"reference"::string') }} as encounter_id,
    {{ fhir_ref_to_id('m.r:"insurance"[0]:"reference"::string') }} as payer_id,
    {{ try_ts('m.r:"authoredOn"::string') }}                    as authored_on,
    m.r:"dosageInstruction"[0]:"timing":"repeat":"period"::float                     as period_val,
    lower(m.r:"dosageInstruction"[0]:"timing":"repeat":"periodUnit"::string)         as period_unit
  from mr m
),

-- Compute STOP from authored_on + period/periodUnit (if provided; else NULL)
mr_window as (
  select
    k.*,
    case
      when k.period_val is not null and k.period_unit in ('s','sec','second') then dateadd(second, k.period_val, k.authored_on)
      when k.period_val is not null and k.period_unit in ('min','minute')     then dateadd(minute, k.period_val, k.authored_on)
      when k.period_val is not null and k.period_unit in ('h','hr','hour')    then dateadd(hour,   k.period_val, k.authored_on)
      when k.period_val is not null and k.period_unit in ('d','day')          then dateadd(day,    k.period_val, k.authored_on)
      when k.period_val is not null and k.period_unit in ('wk','week')        then dateadd(week,   k.period_val, k.authored_on)
      when k.period_val is not null and k.period_unit in ('mo','month')       then dateadd(month,  k.period_val, k.authored_on)
      when k.period_val is not null and k.period_unit in ('a','yr','year')    then dateadd(year,   k.period_val, k.authored_on)
      else null
    end as stop_ts
  from mr_keys k
),

-- Resolve medication from CodeableConcept (preferred) and fallback via MedicationReference
mr_med_cc as (
  select
    w.resource_id,
    w.r:"medicationCodeableConcept":"coding"[0]:"code"::string    as code_cc,
    w.r:"medicationCodeableConcept":"coding"[0]:"display"::string as display_cc,
    w.r:"medicationCodeableConcept":"coding"[0]:"system"::string  as system_cc,
    w.r:"medicationCodeableConcept":"text"::string                as text_cc
  from mr_window w
),
mr_med_ref as (
  select
    w.resource_id,
    {{ fhir_ref_to_id('w.r:"medicationReference":"reference"::string') }} as medication_id
  from mr_window w
),

-- Medication table (when request used a reference)
med as (
  select
    resource_id as medication_id,
    raw_resource:"resource":"code":"coding"[0]:"code"::string    as code_med,
    raw_resource:"resource":"code":"coding"[0]:"display"::string as display_med,
    raw_resource:"resource":"code":"coding"[0]:"system"::string  as system_med
  from {{ ref('fhir_raw_entry') }}
  where resource_type = 'Medication'
),

-- ReasonCode (first)
mr_reason as (
  select
    w.resource_id,
    w.r:"reasonCode"[0]:"coding"[0]:"code"::string    as reason_code,
    coalesce(
      w.r:"reasonCode"[0]:"coding"[0]:"display"::string,
      w.r:"reasonCode"[0]:"text"::string
    )                                                as reason_desc
  from mr_window w
),

-- MedicationDispense facts
disp as (
  select
    {{ fhir_ref_to_id('d.raw_resource:"resource":"subject":"reference"::string') }} as patient_id,
    {{ try_ts('d.raw_resource:"resource":"whenHandedOver"::string') }}              as handed_ts
  from {{ ref('fhir_raw_entry') }} d
  where d.resource_type = 'MedicationDispense'
),

-- Base rows with code/display resolution
base_rows as (
  select
    w.resource_id,
    w.patient_id,
    w.encounter_id,
    w.payer_id,
    w.authored_on,
    w.stop_ts,
    coalesce(cc.code_cc, md.code_med)                                  as code,
    coalesce(cc.display_cc, md.display_med, cc.text_cc)                as description
  from mr_window w
  left join mr_med_cc  cc    on cc.resource_id   = w.resource_id
  left join mr_med_ref mref  on mref.resource_id = w.resource_id
  left join med       md     on md.medication_id = mref.medication_id
),

-- Join dispense events in the window and aggregate counts
base_with_disp as (
  select
    b.*,
    count(d.handed_ts) as dispenses
  from base_rows b
  left join disp d
    on d.patient_id = b.patient_id
   and (
        (b.stop_ts is not null and d.handed_ts between b.authored_on and b.stop_ts)
        or (b.stop_ts is null and to_date(d.handed_ts) = to_date(b.authored_on))
       )
  group by
    b.resource_id, b.patient_id, b.encounter_id, b.payer_id,
    b.authored_on, b.stop_ts, b.code, b.description
)

select
  /* Fully-qualify in ROW_ID to avoid ambiguity after the join below */
  {{ mkhash([
    "bwd.resource_id",
    "coalesce(bwd.patient_id,'')",
    "coalesce(bwd.encounter_id,'')",
    "coalesce(bwd.payer_id,'')",
    "coalesce(to_varchar(bwd.authored_on),'')",
    "coalesce(to_varchar(bwd.stop_ts),'')",
    "coalesce(bwd.code,'')"
  ]) }}                                                 as ROW_ID,

  to_varchar(bwd.authored_on, 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"') as "START",
  to_varchar(bwd.stop_ts,    'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"')  as "STOP",

  bwd.patient_id                                        as PATIENT,
  bwd.payer_id                                          as PAYER,
  bwd.encounter_id                                      as ENCOUNTER,

  bwd.code                                              as CODE,
  bwd.description                                       as DESCRIPTION,

  /* Leave costs NULL (no hard-coded values) */
  cast(null as float)                                   as BASE_COST,
  cast(null as float)                                   as PAYER_COVERAGE,

  bwd.dispenses                                         as DISPENSES,

  cast(null as float)                                   as TOTALCOST,

  r.reason_code                                         as REASONCODE,
  r.reason_desc                                         as REASONDESCRIPTION,

  current_timestamp()                                   as _INGESTED_TS

from base_with_disp bwd
left join mr_reason r
  on r.resource_id = bwd.resource_id

{% if is_incremental() %}
where ROW_ID not in (select ROW_ID from {{ this }})
{% endif %}
