{{ config(materialized='incremental', unique_key='entry_sk', incremental_strategy='merge') }}

with base as (
  select
    raw, src_file, load_ts
  from {{ source('RAW','FHIR_RAW') }}
),
entries as (
  select
    b.src_file,
    b.load_ts,
    e.value as entry,  -- VARIANT of each Bundle.entry
    entry:resource:"resourceType"::string as resource_type,
    {{ strip_urn_uuid("(entry:resource:id)::string") }} as resource_id
  from base b,
       lateral flatten(input => b.raw:entry) e
)
select
  {{ sk(["src_file", "resource_id", "resource_type"]) }} as entry_sk,
  src_file,
  load_ts,
  resource_type,
  resource_id,
  entry as raw_resource
from entries e2
{% if is_incremental() %}
where not exists (
  select 1
  from {{ this }} t
  where t.src_file = e2.src_file
    and t.resource_id = e2.resource_id
)
{% endif %}
