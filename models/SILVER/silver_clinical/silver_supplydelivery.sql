{{ config(
  schema='SILVER_CLINICAL',
  alias='SUPPLY_DELIVERY',
  materialized='incremental',
  incremental_strategy='merge',
  unique_key=['record_sk'],
  on_schema_change='sync_all_columns'
) }}

with
px as (
  select src_system, src_patient_id, person_sk
  from {{ ref('patient_xwalk') }}
),
ex as (
  select src_system, encounter_id as src_encounter_id, encounter_sk
  from {{ ref('encounter_xwalk') }}
),

/* -------- FHIR SupplyDelivery -------- */
fhir as (
  select
    'FHIR'                                        as src_system,
    resource_id::string                           as src_supply_id,
    patient_id::string                            as src_patient_id,
    null::string                                  as src_encounter_id,

    upper(trim(status))                           as status,
    {{ to_ts_safe('OCCURRENCE_TS') }}             as occurred_ts,

    type_code::string                             as item_type_code,
    type_display                                  as item_type_display,
    type_system                                   as item_type_system,

    item_code::string                             as item_code,
    item_display                                  as item_display,
    item_system                                   as item_system,
    item_text                                     as item_text,

    to_decimal(to_number(qty_value), 18, 6)   as quantity,

    {{ to_ts_safe('_INGESTED_TS') }}              as src__ingested_ts
  from {{ source('BRONZE_FHIR','BRONZE_FHIR_SupplyDelivery') }}
),

/* -------- CSV Supplies -------- */
csv as (
  select
    'CSV'                                         as src_system,
    {{ mkhash([
      "'CSV'",
      "patient::string",
      "encounter::string",
      "code::string",
      "coalesce(to_varchar(" ~ to_date_safe('"DATE"') ~ "),'')"
    ]) }}                                         as src_supply_id,
    patient::string                               as src_patient_id,
    encounter::string                             as src_encounter_id,

    'COMPLETED'                                   as status,
    {{ to_date_safe('"DATE"') }}::timestamp_ntz   as occurred_ts,

    null::string                                  as item_type_code,
    null::string                                  as item_type_display,
    null::string                                  as item_type_system,

    code::string                                  as item_code,
    description                                   as item_display,
    null::string                                  as item_system,
    null::string                                  as item_text,

    to_decimal(to_number(quantity), 18, 6)    as quantity,

    {{ to_ts_safe('_INGESTED_TS') }}              as src__ingested_ts
  from {{ source('BRONZE_CSV','BRONZE_CSV_SUPPLIES') }}
),

u as (
  select * from fhir
  union all
  select * from csv
),

joined as (
  select
    u.*,
    px.person_sk,
    ex.encounter_sk
  from u
  left join px
    on px.src_system = u.src_system
   and px.src_patient_id = u.src_patient_id
  left join ex
    on ex.src_system = u.src_system
   and ex.src_encounter_id = u.src_encounter_id
),

final as (
  select
    {{ mkhash(["'SUPD'", "src_system", "src_supply_id"]) }} as record_sk,
    *
  from joined
)

select
  record_sk,
  person_sk,
  encounter_sk,

  src_system,
  src_supply_id,
  src_patient_id,
  src_encounter_id,

  status,
  occurred_ts,

  item_type_code, item_type_display, item_type_system,
  item_code, item_display, item_system, item_text,

  quantity,
  src__ingested_ts
from final
{{ is_incremental_newer_ts('src__ingested_ts') }}
qualify row_number() over (
  partition by src_system, src_supply_id
  order by src__ingested_ts desc
) = 1
