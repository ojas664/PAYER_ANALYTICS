{{ config(
  schema='SILVER_CLINICAL',
  alias='DOCUMENT_REFERENCE',
  materialized='incremental',
  incremental_strategy='merge',
  unique_key=['record_sk'],
  on_schema_change='sync_all_columns'
) }}

with px as (
  select src_system, src_patient_id, person_sk
  from {{ ref('patient_xwalk') }}
),
-- FIX: alias encounter_id -> src_encounter_id to match downstream join
ex as (
  select
    src_system,
    encounter_id as src_encounter_id,
    encounter_sk
  from {{ ref('encounter_xwalk') }}
),

/* -------- FHIR DocumentReference -------- */
fhir as (
  select
    'FHIR'                              as src_system,
    resource_id::string                 as src_document_id,
    patient_id::string                  as src_patient_id,
    encounter_id::string                as src_encounter_id,

    upper(trim(status))                 as status,

    {{ to_ts_safe('DOC_DATE') }}        as doc_ts,

    type_code_1::string                 as type_code_1,
    {{ nullif_trim("type_display_1") }} as type_display_1,
    type_system_1                       as type_system_1,

    type_code_2::string                 as type_code_2,
    {{ nullif_trim("type_display_2") }} as type_display_2,
    type_system_2                       as type_system_2,

    category_code::string               as category_code,
    {{ nullif_trim("category_display") }} as category_display,
    category_system                     as category_system,

    {{ to_ts_safe('CTX_START') }}       as ctx_start_ts,
    {{ to_ts_safe('CTX_END') }}         as ctx_end_ts,

    {{ nullif_trim("author_display") }} as author_display,
    author_reference                    as author_reference,
    author_id                           as author_id,

    {{ nullif_trim("custodian_display") }} as custodian_display,
    custodian_reference                 as custodian_reference,
    custodian_id                        as custodian_id,

    identifier_system_1                 as identifier_system_1,
    identifier_value_1                  as identifier_value_1,
    meta_profile_1                      as meta_profile_1,

    content_type                        as content_type,
    content_base64                      as content_base64,

    content_format_code                 as content_format_code,
    content_format_display              as content_format_display,
    content_format_system               as content_format_system,

    {{ to_ts_safe('_INGESTED_TS') }}    as src__ingested_ts
  from {{ source('BRONZE_FHIR','BRONZE_FHIR_DocumentReference') }}
),

joined as (
  select f.*, px.person_sk, ex.encounter_sk
  from fhir f
  left join px
    on px.src_system     = f.src_system
   and px.src_patient_id = f.src_patient_id
  left join ex
    on ex.src_system       = f.src_system
   and ex.src_encounter_id = f.src_encounter_id
),

final as (
  select
    {{ mkhash(["'DOCREF'", "src_system", "src_document_id"]) }} as record_sk,
    *
  from joined
)

select
  record_sk,
  person_sk,
  encounter_sk,
  src_system,
  src_document_id,
  src_patient_id,
  src_encounter_id,
  status,
  doc_ts,
  type_code_1, type_display_1, type_system_1,
  type_code_2, type_display_2, type_system_2,
  category_code, category_display, category_system,
  ctx_start_ts, ctx_end_ts,
  author_display, author_reference, author_id,
  custodian_display, custodian_reference, custodian_id,
  identifier_system_1, identifier_value_1, meta_profile_1,
  content_type, content_base64,
  content_format_code, content_format_display, content_format_system,
  src__ingested_ts
from final
{{ is_incremental_newer_ts('src__ingested_ts') }}
qualify row_number() over (
  partition by src_system, src_document_id
  order by src__ingested_ts desc
) = 1
