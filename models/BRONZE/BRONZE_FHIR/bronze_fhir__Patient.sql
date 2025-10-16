-- models/BRONZE/BRONZE_FHIR/bronze_fhir__Patient.sql
{{ config(
  schema='BRONZE_FHIR',
  alias='BRONZE_FHIR_Patient',
  materialized='incremental',
  unique_key='patient_id',
  incremental_strategy='merge',
  on_schema_change='append_new_columns'
) }}

with base as (
  select
    resource_id,
    raw_resource:"resource" as r
  from {{ ref('fhir_raw_entry') }}
  where resource_type = 'Patient'
),

-- Choose best name (official > usual > first)
names as (
  select
    b.resource_id,
    n.value:"use"::string           as name_use,
    n.value:"family"::string        as family,
    n.value:"given"[0]::string      as given1,
    n.value:"given"[1]::string      as given2,
    n.value:"prefix"[0]::string     as prefix1,
    n.value:"suffix"[0]::string     as suffix1,
    row_number() over (
      partition by b.resource_id
      order by case n.value:"use"::string when 'official' then 1 when 'usual' then 2 else 3 end, n.index
    ) as rn
  from base b,
       lateral flatten(input => b.r:"name", outer => true) n
),
name0 as (select * from names where rn = 1),

-- Telecoms (home, mobile, email)
telecom as (
  select
    b.resource_id,
    t.value:"system"::string as system,
    t.value:"use"::string    as use,
    t.value:"value"::string  as value
  from base b,
       lateral flatten(input => b.r:"telecom", outer => true) t
),
telecom_agg as (
  select
    resource_id,
    max(iff(system='phone' and (use='home' or use is null), value, null))   as phone_home,
    max(iff(system='phone' and use='mobile', value, null))                  as phone_mobile,
    max(iff(system='email', value, null))                                   as email
  from telecom
  group by resource_id
),

-- Address (prefer home; pick first by priority)
addr as (
  select
    b.resource_id,
    a.value:"use"::string        as addr_use,
    a.value:"line"[0]::string    as line1,
    a.value:"line"[1]::string    as line2,
    a.value:"city"::string       as city,
    a.value:"state"::string      as state,
    a.value:"postalCode"::string as postal_code,
    a.value:"country"::string    as country,
    row_number() over (
      partition by b.resource_id
      order by case a.value:"use"::string when 'home' then 1 when 'work' then 2 else 3 end, a.index
    ) as rn
  from base b,
       lateral flatten(input => b.r:"address", outer => true) a
),
addr0 as (select * from addr where rn = 1),

-- Geolocation extension on any address (latitude/longitude)
addr_geo as (
  select
    b.resource_id,
    max(iff(ext.value:"url"::string='http://hl7.org/fhir/StructureDefinition/geolocation'
            and sub.value:"url"::string='latitude',
            sub.value:"valueDecimal"::float, null))  as latitude,
    max(iff(ext.value:"url"::string='http://hl7.org/fhir/StructureDefinition/geolocation'
            and sub.value:"url"::string='longitude',
            sub.value:"valueDecimal"::float, null))  as longitude
  from base b,
       lateral flatten(input => b.r:"address", outer => true) a,
       lateral flatten(input => a.value:"extension", outer => true) ext,
       lateral flatten(input => ext.value:"extension", outer => true) sub
  group by b.resource_id
),

-- Identifiers (MRN, SSN, DL, Passport)
ids as (
  select
    b.resource_id,
    max(iff(id.value:"type":"coding"[0]:"code"::string='MR',  id.value:"value"::string, null))  as mrn,
    max(iff(id.value:"type":"coding"[0]:"code"::string='SS',  id.value:"value"::string, null))  as ssn,
    max(iff(id.value:"type":"coding"[0]:"code"::string='DL',  id.value:"value"::string, null))  as drivers_license,
    max(iff(id.value:"type":"coding"[0]:"code"::string='PPN', id.value:"value"::string, null))  as passport_number
  from base b,
       lateral flatten(input => b.r:"identifier", outer => true) id
  group by b.resource_id
),

-- US Core extensions (race, ethnicity, birth sex, birth place, mother’s maiden name)
ext_uscore as (
  select
    b.resource_id,
    max(iff(e.value:"url"::string='http://hl7.org/fhir/us/core/StructureDefinition/us-core-race',
            e.value:"extension"[1]:"valueString"::string, null))                             as race_text,
    max(iff(e.value:"url"::string='http://hl7.org/fhir/us/core/StructureDefinition/us-core-ethnicity',
            e.value:"extension"[1]:"valueString"::string, null))                             as ethnicity_text,
    max(iff(e.value:"url"::string='http://hl7.org/fhir/us/core/StructureDefinition/us-core-birthsex',
            e.value:"valueCode"::string, null))                                              as birth_sex_code,
    max(iff(e.value:"url"::string='http://hl7.org/fhir/StructureDefinition/patient-birthPlace',
            e.value:"valueAddress":"city"::string, null))                                    as birth_place_city,
    max(iff(e.value:"url"::string='http://hl7.org/fhir/StructureDefinition/patient-birthPlace',
            e.value:"valueAddress":"state"::string, null))                                   as birth_place_state,
    max(iff(e.value:"url"::string='http://hl7.org/fhir/StructureDefinition/patient-birthPlace',
            e.value:"valueAddress":"country"::string, null))                                 as birth_place_country,
    max(iff(e.value:"url"::string='http://hl7.org/fhir/StructureDefinition/patient-mothersMaidenName',
            e.value:"valueString"::string, null))                                            as mothers_maiden_name
  from base b,
       lateral flatten(input => b.r:"extension", outer => true) e
  group by b.resource_id
),

-- Preferred language
comm0 as (
  select
    b.resource_id,
    c.value:"language":"coding"[0]:"code"::string    as language_code,
    c.value:"language":"coding"[0]:"display"::string as language_display,
    c.value:"language":"coding"[0]:"system"::string  as language_system,
    c.value:"language":"text"::string                as language_text,
    row_number() over (partition by b.resource_id order by c.index) as rn
  from base b,
       lateral flatten(input => b.r:"communication", outer => true) c
  qualify rn = 1
)

select
  b.resource_id                                           as patient_id,

  -- Names
  n.given1                                                as first_name,
  n.given2                                                as middle_name,
  n.family                                                as last_name,
  n.prefix1                                               as name_prefix,
  n.suffix1                                               as name_suffix,

  -- Demographics
  b.r:"gender"::string                                    as gender,
  try_to_date(b.r:"birthDate"::string)                    as birth_date,
  {{ try_ts('b.r:"deceasedDateTime"::string') }}          as deceased_ts,
  iff(b.r:"multipleBirthBoolean"::boolean, true, null)    as multiple_birth_flag,
  b.r:"multipleBirthInteger"::int                         as multiple_birth_count,
  b.r:"maritalStatus":"coding"[0]:"code"::string          as marital_status_code,
  b.r:"maritalStatus":"coding"[0]:"display"::string       as marital_status_display,

  -- Language
  c.language_code, c.language_display, c.language_system, c.language_text,

  -- Address
  a.line1                                                 as address_line1,
  a.line2                                                 as address_line2,
  a.city                                                  as address_city,
  a.state                                                 as address_state,
  a.postal_code                                           as address_postal,
  a.country                                               as address_country,
  g.latitude, g.longitude,

  -- Telecom
  t.phone_home, t.phone_mobile, t.email,

  -- Identifiers
  i.mrn, i.ssn, i.drivers_license, i.passport_number,

  -- US Core extensions
  e.race_text, e.ethnicity_text, e.birth_sex_code,
  e.birth_place_city, e.birth_place_state, e.birth_place_country,
  e.mothers_maiden_name,

  -- Meta
  b.r:"meta":"profile"[0]::string                         as meta_profile_1,
  b.r:"resourceType"::string                              as resource_type,

  current_timestamp()                                     as _INGESTED_TS
from base b
left join name0       n on n.resource_id = b.resource_id
left join telecom_agg t on t.resource_id = b.resource_id
left join addr0       a on a.resource_id = b.resource_id
left join addr_geo    g on g.resource_id = b.resource_id
left join ids         i on i.resource_id = b.resource_id
left join ext_uscore  e on e.resource_id = b.resource_id
left join comm0       c on c.resource_id = b.resource_id

{% if is_incremental() %}
where b.resource_id not in (select patient_id from {{ this }})
{% endif %}
