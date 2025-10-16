{{ config(
  schema='BRONZE_FHIR',
  alias='BRONZE_FHIR_CarePlan',
  materialized='incremental',
  unique_key='ID',
  incremental_strategy='merge',
  on_schema_change='append_new_columns'
) }}

with src as (
  select
    resource_id,
    raw_resource:"resource" as r
  from {{ ref('fhir_raw_entry') }}
  where resource_type = 'CarePlan'
),

ts as (
  select
    s.resource_id,
    s.r,
    {{ try_ts('s.r:"period":"start"::string') }} as period_start_ts,
    {{ try_ts('s.r:"period":"end"::string') }}   as period_end_ts
  from src s
)

select
  /* Id */
  t.resource_id                                                       as ID,

  /* Dates formatted like your example (DD-MM-YYYY). Quote reserved words. */
  to_varchar(t.period_start_ts, 'DD-MM-YYYY')                         as "START",
  to_varchar(t.period_end_ts,   'DD-MM-YYYY')                         as "STOP",

  /* References */
  {{ fhir_ref_to_id('t.r:"subject":"reference"::string') }}           as PATIENT,
  {{ fhir_ref_to_id('t.r:"encounter":"reference"::string') }}         as ENCOUNTER,

  /* Activity[0].detail.code.coding[0] */
  t.r:"activity"[0]:"detail":"code":"coding"[0]:"code"::string        as CODE,
  coalesce(
    t.r:"activity"[0]:"detail":"code":"coding"[0]:"display"::string,
    t.r:"activity"[0]:"detail":"code":"text"::string
  )                                                                   as DESCRIPTION,

  /* Reason (from activity[0].detail.reasonCode[0]) */
  t.r:"activity"[0]:"detail":"reasonCode"[0]:"coding"[0]:"code"::string    as REASONCODE,
  coalesce(
    t.r:"activity"[0]:"detail":"reasonCode"[0]:"coding"[0]:"display"::string,
    t.r:"activity"[0]:"detail":"reasonCode"[0]:"text"::string
  )                                                                        as REASONDESCRIPTION,

  /* (Optional to keep lineage/debugging; safe to drop if you want a minimal table)
     t.r:"status"::string  as STATUS,
     t.r:"intent"::string  as INTENT,
  */

  current_timestamp()                                                 as _INGESTED_Ts

from ts t
{% if is_incremental() %}
where t.resource_id not in (select ID from {{ this }})
{% endif %}
