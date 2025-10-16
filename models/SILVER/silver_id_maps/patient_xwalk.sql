{{ config(
  schema='SILVER_ID_MAPS',
  alias='PATIENT_XWALK',
  materialized='incremental',
  incremental_strategy='merge',
  unique_key=['src_system','src_patient_id'],
  on_schema_change='sync_all_columns'
) }}

-- =========================
-- FHIR
-- =========================
with fhir as (
  select
    'FHIR'                                           as src_system,
    p.patient_id::string                             as src_patient_id,

    lower({{ clean_name("coalesce(p.last_name ,'')") }})  as ln_norm,
    lower({{ clean_name("coalesce(p.first_name,'')") }})  as fn_norm,

    {{ to_date_safe('p.birth_date') }}               as dob,
    {{ nullif_trim('p.mrn::string') }}               as mrn,

    {{ nullif_trim('p.gender::string') }}            as gender_raw,
    {{ to_ts_safe('p.deceased_ts') }}                as deceased_ts,
    {{ nullif_trim('p.ssn::string') }}               as ssn_raw,
    {{ nullif_trim('p.address_postal::string') }}    as zip_raw,

    {{ to_ts_safe('p._INGESTED_TS') }}               as src__ingested_ts
  from {{ source('BRONZE_FHIR','BRONZE_FHIR_Patient') }} p
  {% if is_incremental() %}
  where {{ to_ts_safe('p._INGESTED_TS') }} > (select coalesce(max(src__ingested_ts),'1900-01-01') from {{ this }})
  {% endif %}
),

-- =========================
-- HL7
-- =========================
hl7 as (
  select
    'HL7'                                           as src_system,
    h.patient_id::string                            as src_patient_id,

    lower({{ clean_name("coalesce(h.name_family,'')") }}) as ln_norm,
    lower({{ clean_name("coalesce(h.name_given ,'')") }}) as fn_norm,

    to_date({{ to_ts_safe('h.dob_tz') }})           as dob,
    cast(null as string)                            as mrn,

    {{ nullif_trim('h.sex::string') }}              as gender_raw,
    cast(null as timestamp_ntz)                     as deceased_ts,
    {{ nullif_trim('h.ssn::string') }}              as ssn_raw,
    {{ nullif_trim('h.zip::string') }}              as zip_raw,

    {{ to_ts_safe('h._INGESTED_TS') }}              as src__ingested_ts
  from {{ source('BRONZE_HL7','BRONZE_HL7_PATIENT') }} h
  {% if is_incremental() %}
  where {{ to_ts_safe('h._INGESTED_TS') }} > (select coalesce(max(src__ingested_ts),'1900-01-01') from {{ this }})
  {% endif %}
),

-- =========================
-- CSV
-- =========================
csvp as (
  select
    'CSV'                                           as src_system,
    c.id::string                                    as src_patient_id,

    lower({{ clean_name("coalesce(c.last ,'')") }}) as ln_norm,
    lower({{ clean_name("coalesce(c.first,'')") }}) as fn_norm,

    {{ to_date_safe('c.birthdate') }}               as dob,
    cast(null as string)                            as mrn,

    {{ nullif_trim('c.gender::string') }}           as gender_raw,
    cast(null as timestamp_ntz)                     as deceased_ts,
    {{ nullif_trim('c.ssn::string') }}              as ssn_raw,
    {{ nullif_trim('c.zip::string') }}              as zip_raw,

    {{ to_ts_safe('c._INGESTED_TS') }}              as src__ingested_ts
  from {{ source('BRONZE_CSV','BRONZE_CSV_PATIENTS') }} c
  {% if is_incremental() %}
  where {{ to_ts_safe('c._INGESTED_TS') }} > (select coalesce(max(src__ingested_ts),'1900-01-01') from {{ this }})
 {% endif %}
),

-- =========================
-- UNION + SOURCE RANK
-- =========================
u as (
  select * from fhir
  union all select * from hl7
  union all select * from csvp
),

scored as (
  select
    u.*,
    case u.src_system when 'FHIR' then 1 when 'HL7' then 2 else 3 end as src_rank,
    case when src_system = 'FHIR' then src_patient_id end             as fhir_id_for_hash,
    case when src_system = 'CSV'  then src_patient_id end             as csv_id_for_hash
  from u
),

-- =========================
-- PERSON KEY - FIXED TO 5 ARGUMENTS
-- =========================
collapsed as (
  select
    {{ person_key(
        'mrn', 
        
        'ssn_raw',  
        
        "COALESCE(fhir_id_for_hash, csv_id_for_hash)", 
        
        'TO_VARCHAR(dob)',
        
        "CONCAT(ln_norm, '|', fn_norm)"  
      ) }} as person_sk,
    *
  from scored
),

-- =========================
-- FINAL SELECT (revised per requirements)
-- =========================
final as (
select
  person_sk,
  src_system,
  src_patient_id,

  {{ nullif_trim('ln_norm') }}  as last_name_norm,
  {{ nullif_trim('fn_norm') }}  as first_name_norm,

  dob,

  /* MRN: keep type, plus user-friendly fallback */
  coalesce({{ nullif_trim('mrn') }}, 'Not available') as mrn,

  /* Gender normalization → Male / Female / Unknown (catch more codes) */
  case
    when upper(trim(gender_raw)) in ('M','MALE','MAN','BOY') then 'Male'
    when upper(trim(gender_raw)) in ('F','FEMALE','WOMAN','GIRL') then 'Female'
    when upper(trim(gender_raw)) in (
      'U','UNK','UNKNOWN','UNSPECIFIED','OTHER','O','X','NB','NONBINARY','NON-BINARY','INTERSEX','I','NA','N/A','N','NULL',''
    ) then 'Unknown'
    else 'Unknown'
  end as gender,

  /* Keep raw timestamp as-is (no life-status field) */
  deceased_ts,

  /* SSN normalization: formatted + masked + display fallback */
  case
    when length(regexp_replace(coalesce(ssn_raw,''),'[^0-9]','')) = 9
      then concat(
             substr(regexp_replace(ssn_raw,'[^0-9]',''),1,3), '-',
             substr(regexp_replace(ssn_raw,'[^0-9]',''),4,2), '-',
             substr(regexp_replace(ssn_raw,'[^0-9]',''),6,4)
           )
    else null
  end as ssn_formatted,
  case
    when length(regexp_replace(coalesce(ssn_raw,''),'[^0-9]','')) = 9
      then concat('***-**-', right(regexp_replace(ssn_raw,'[^0-9]',''),4))
    else null
  end as ssn_masked,
  coalesce(
    case
      when length(regexp_replace(coalesce(ssn_raw,''),'[^0-9]','')) = 9
        then concat(
               substr(regexp_replace(ssn_raw,'[^0-9]',''),1,3), '-',
               substr(regexp_replace(ssn_raw,'[^0-9]',''),4,2), '-',
               substr(regexp_replace(ssn_raw,'[^0-9]',''),6,4)
             )
      else null
    end,
    'Not available'
  ) as ssn_display,

  /* ZIP normalization (ZIP5 & ZIP9) + display fallback */
  case
    when length(regexp_replace(coalesce(zip_raw,''),'[^0-9]','')) >= 5
      then substr(regexp_replace(zip_raw,'[^0-9]',''),1,5)
    else null
  end as zip5,
  case
    when length(regexp_replace(coalesce(zip_raw,''),'[^0-9]','')) >= 9
      then concat(substr(regexp_replace(zip_raw,'[^0-9]',''),1,5), '-', substr(regexp_replace(zip_raw,'[^0-9]',''),6,4))
    else null
  end as zip9,
  coalesce(
    case
      when length(regexp_replace(coalesce(zip_raw,''),'[^0-9]','')) >= 9
        then concat(substr(regexp_replace(zip_raw,'[^0-9]',''),1,5), '-', substr(regexp_replace(zip_raw,'[^0-9]',''),6,4))
      when length(regexp_replace(coalesce(zip_raw,''),'[^0-9]','')) >= 5
        then substr(regexp_replace(zip_raw,'[^0-9]',''),1,5)
      else null
    end,
    'Not available'
  ) as zip_display,

  src__ingested_ts
from collapsed
)

select *
from final
{{ is_incremental_newer_ts('src__ingested_ts') }}
qualify row_number() over (
  partition by src_system, src_patient_id
  order by src__ingested_ts desc
) = 1