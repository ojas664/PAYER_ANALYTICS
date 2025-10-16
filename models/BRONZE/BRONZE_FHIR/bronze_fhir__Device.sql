{{ config(
  schema='BRONZE_FHIR',
  alias='BRONZE_FHIR_Device',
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
  where resource_type = 'Device'
)

select
  resource_id,

  -- References
  {{ fhir_ref_to_id('r:"patient":"reference"::string') }} as patient_id,

  -- Core device fields
  r:"status"::string                                as status,

  -- Device type
  r:"type":"coding"[0]:"code"::string               as type_code,
  r:"type":"coding"[0]:"system"::string             as type_system,
  r:"type":"coding"[0]:"display"::string            as type_display,
  r:"type":"text"::string                           as type_text,

  -- Device name (first entry)
  r:"deviceName"[0]:"name"::string                  as device_name,
  r:"deviceName"[0]:"type"::string                  as device_name_type,

  -- Identifiers
  r:"distinctIdentifier"::string                    as distinct_identifier,
  r:"serialNumber"::string                          as serial_number,
  r:"lotNumber"::string                             as lot_number,

  -- Dates (NTZ)
  try_to_timestamp_ntz(r:"manufactureDate"::string) as manufacture_dt,
  try_to_timestamp_ntz(r:"expirationDate"::string)  as expiration_dt,

  -- UDI
  r:"udiCarrier"[0]:"deviceIdentifier"::string      as udi_device_identifier,
  r:"udiCarrier"[0]:"carrierHRF"::string            as udi_carrier_hrf,

  -- audit timestamp
  current_timestamp()::timestamp_ntz                as _INGESTED_TS

from src

{% if is_incremental() %}
  where resource_id not in (select resource_id from {{ this }})
{% endif %}
