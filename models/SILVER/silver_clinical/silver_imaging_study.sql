{{ config(
  schema='SILVER_CLINICAL',
  alias='IMAGING_STUDY',
  materialized='incremental',
  incremental_strategy='merge',
  unique_key=['record_sk'],
  on_schema_change='sync_all_columns'
) }}

with px as (
  select src_system, src_patient_id, person_sk
  from {{ ref('patient_xwalk') }}
),
ex as (
  -- FIX: alias to src_encounter_id to match downstream join
  select
    src_system,
    encounter_id as src_encounter_id,
    encounter_sk
  from {{ ref('encounter_xwalk') }}
),

{% if is_incremental() %}
last_run as (
  select coalesce(max(src__ingested_ts), to_timestamp_ntz('1900-01-01')) as max_ingested_ts
  from {{ this }}
),
{% endif %}

fhir as (
  select
    'FHIR' as src_system,
    nullif(trim(resource_id::string), '')        as src_study_id,
    nullif(trim(patient_id::string), '')         as src_patient_id,
    nullif(trim(encounter_id::string), '')       as src_encounter_id,

    upper(trim(status))                          as status,
    {{ to_ts_safe('started_ts') }}               as started_ts,
    try_to_number(number_of_series)              as number_of_series,
    try_to_number(number_of_instances)           as number_of_instances,

    nullif(trim(identifier_use), '')             as identifier_use,
    nullif(trim(identifier_system), '')          as identifier_system,
    nullif(trim(identifier_value), '')           as identifier_value,

    nullif(trim(procedure_text), '')             as procedure_text,
    nullif(trim(procedure_code::string), '')     as procedure_code,
    nullif(trim(procedure_system), '')           as procedure_system,
    nullif(trim(procedure_display), '')          as procedure_display,

    nullif(trim(location_display), '')           as location_display,
    nullif(trim(location_id), '')                as location_id,

    nullif(trim(series_uid), '')                 as series_uid,
    try_to_number(series_number)                 as series_number,
    {{ to_ts_safe('series_started_ts') }}        as series_started_ts,
    try_to_number(series_number_of_instances)    as series_number_of_instances,

    nullif(trim(series_modality_code), '')       as series_modality_code,
    nullif(trim(series_modality_system), '')     as series_modality_system,
    nullif(trim(series_modality_display), '')    as series_modality_display,

    nullif(trim(series_body_site_code), '')      as series_body_site_code,
    nullif(trim(series_body_site_system), '')    as series_body_site_system,
    nullif(trim(series_body_site_display), '')   as series_body_site_display,

    nullif(trim(instance_uid), '')               as instance_uid,
    try_to_number(instance_number)               as instance_number,
    nullif(trim(instance_title), '')             as instance_title,
    nullif(trim(instance_sop_class_code), '')    as instance_sop_class_code,
    nullif(trim(instance_sop_class_system), '')  as instance_sop_class_system,

    {{ to_ts_safe('_INGESTED_TS') }}             as src__ingested_ts
  from {{ source('BRONZE_FHIR','BRONZE_FHIR_ImagingStudy') }}
  {% if is_incremental() %}
  cross join last_run
  where {{ to_ts_safe('_INGESTED_TS') }} > last_run.max_ingested_ts
  {% endif %}
),

csv as (
  select
    'CSV' as src_system,
    nullif(trim(id::string), '')                 as src_study_id,
    nullif(trim(patient::string), '')            as src_patient_id,
    nullif(trim(encounter::string), '')          as src_encounter_id,

    null::string                                 as status,
    {{ to_date_safe('"DATE"') }}::timestamp_ntz  as started_ts,
    null::number                                 as number_of_series,
    null::number                                 as number_of_instances,

    null::string                                 as identifier_use,
    null::string                                 as identifier_system,
    null::string                                 as identifier_value,

    null::string                                 as procedure_text,
    nullif(trim(procedure_code::string), '')     as procedure_code,
    null::string                                 as procedure_system,
    null::string                                 as procedure_display,

    null::string                                 as location_display,
    null::string                                 as location_id,

    nullif(trim(series_uid), '')                 as series_uid,
    null::number                                 as series_number,
    {{ to_date_safe('"DATE"') }}::timestamp_ntz  as series_started_ts,
    null::number                                 as series_number_of_instances,

    nullif(trim(modality_code), '')              as series_modality_code,
    null::string                                 as series_modality_system,
    nullif(trim(modality_description), '')       as series_modality_display,

    nullif(trim(bodysite_code), '')              as series_body_site_code,
    null::string                                 as series_body_site_system,
    nullif(trim(bodysite_description), '')       as series_body_site_display,

    nullif(trim(instance_uid), '')               as instance_uid,
    null::number                                 as instance_number,
    null::string                                 as instance_title,
    nullif(trim(sop_code), '')                   as instance_sop_class_code,
    null::string                                 as instance_sop_class_system,

    {{ to_ts_safe('_INGESTED_TS') }}             as src__ingested_ts
  from {{ source('BRONZE_CSV','BRONZE_CSV_IMAGING_STUDIES') }}
  {% if is_incremental() %}
  cross join last_run
  where {{ to_ts_safe('_INGESTED_TS') }} > last_run.max_ingested_ts
  {% endif %}
),

u as (
  select * from fhir
  union all select * from csv
),

joined as (
  select u.*, px.person_sk, ex.encounter_sk
  from u
  left join px
    on px.src_system = u.src_system
   and px.src_patient_id = u.src_patient_id
  left join ex
    on ex.src_system = u.src_system
   and ex.src_encounter_id = u.src_encounter_id
),

collapsed as (
  select
    {{ mkhash(["'IMG'", "src_system", "coalesce(src_study_id,'')", "coalesce(instance_uid,'')"]) }} as record_sk,
    *
  from joined
)

select
  record_sk,
  person_sk,
  encounter_sk,
  src_system,
  src_study_id,
  src_patient_id,
  src_encounter_id,
  status,
  started_ts, number_of_series, number_of_instances,
  identifier_use, identifier_system, identifier_value,
  procedure_text, procedure_code, procedure_system, procedure_display,
  location_display, location_id,
  series_uid, series_number, series_started_ts, series_number_of_instances,
  series_modality_code, series_modality_system, series_modality_display,
  series_body_site_code, series_body_site_system, series_body_site_display,
  instance_uid, instance_number, instance_title,
  instance_sop_class_code, instance_sop_class_system,
  src__ingested_ts
from collapsed
qualify row_number() over (
  partition by src_system, src_study_id, coalesce(instance_uid,'')
  order by src__ingested_ts desc
) = 1
