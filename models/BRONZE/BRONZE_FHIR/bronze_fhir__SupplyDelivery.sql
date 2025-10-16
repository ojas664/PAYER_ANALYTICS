{{ config(
  schema='BRONZE_FHIR',
  alias='BRONZE_FHIR_SupplyDelivery',
  materialized='incremental',
  unique_key='resource_id',
  incremental_strategy='merge',
  on_schema_change='append_new_columns'
) }}

with src as (
  select
    resource_id,
    raw_resource:"resource" as r
  from {{ ref('fhir_raw_entry') }}
  where resource_type = 'SupplyDelivery'
)

select
  -- keys
  resource_id,

  -- references
  {{ fhir_ref_to_id('r:"patient":"reference"::string') }}       as patient_id,

  -- main attributes
  r:"status"::string                                            as status,
  try_to_timestamp_ntz(r:"occurrenceDateTime"::string)          as occurrence_ts,

  -- type (first coding)
  r:"type":"coding"[0]:"code"::string                           as type_code,
  r:"type":"coding"[0]:"display"::string                        as type_display,
  r:"type":"coding"[0]:"system"::string                         as type_system,

  -- supplied item (codeable concept - first coding)
  r:"suppliedItem":"itemCodeableConcept":"coding"[0]:"code"::string     as item_code,
  r:"suppliedItem":"itemCodeableConcept":"coding"[0]:"display"::string  as item_display,
  r:"suppliedItem":"itemCodeableConcept":"coding"[0]:"system"::string   as item_system,
  r:"suppliedItem":"itemCodeableConcept":"text"::string                 as item_text,

  -- quantity
  r:"suppliedItem":"quantity":"value"::float                     as qty_value,

  -- audit
  current_timestamp()::timestamp_ntz                             as _INGESTED_TS

from src

{% if is_incremental() %}
  where resource_id not in (select resource_id from {{ this }})
{% endif %}
