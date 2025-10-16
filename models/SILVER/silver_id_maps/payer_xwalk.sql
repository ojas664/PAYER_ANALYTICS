{{ config(
  schema='SILVER_ID_MAPS',
  alias='PAYER_XWALK',
  materialized='incremental',
  incremental_strategy='merge',
  unique_key=['src_system', 'payer_id'],
  on_schema_change='sync_all_columns'
) }}

-- ============================================================
-- 1) RAW SOURCES
-- ============================================================
with csv_payer as (
  select
    'CSV' as src_system,
    id::string                       as payer_id,
    name                             as payer_name,
    {{ to_ts_safe('_INGESTED_TS') }} as src__ingested_ts
  from {{ source('BRONZE_CSV','BRONZE_CSV_PAYERS') }}
),

hl7_ins as (
  select
    'HL7' as src_system,
    plan_id::string                  as payer_id,
    payer_name                       as payer_name,
    {{ to_ts_safe('_INGESTED_TS') }} as src__ingested_ts
  from {{ source('BRONZE_HL7','BRONZE_HL7_INSURANCE') }}
),

/* Use stable FHIR payer SKs from your auto map */
fhir_payer as (
  select
    'FHIR'            as src_system,
    PAYER_SK          as payer_id,        -- stable id from upstream map
    NAME_NORM         as payer_name,      -- normalized name
    SRC__INGESTED_TS  as src__ingested_ts
  from {{ ref('PAYER_ID_MAP_AUTO_FHIR') }}
),

-- ============================================================
-- 2) UNION + BASIC CLEAN
--    - normalize payer_name
--    - scrub payer_id of control chars
-- ============================================================
u as (
  select * from csv_payer
  union all select * from hl7_ins
  union all select * from fhir_payer
),

base as (
  select
    src_system,
    {{ nullif_trim("regexp_replace(coalesce(payer_id,''),'[[:cntrl:]]','')") }} as payer_id,
    /* Upper + collapse whitespace + strip ctrl chars for a readable normalized name */
    {{ nullif_trim("upper(" ~ clean_org_name('payer_name') ~ ")") }}            as payer_name_norm,
    src__ingested_ts
  from u
  where payer_id is not null and payer_id <> ''
),

-- ============================================================
-- 3) CANONICALIZATION
--    - Build a compact key from the name (remove spaces, hyphens, underscores)
--    - Apply a synonym map so short/long forms coalesce
-- ============================================================
with_keys as (
  select
    b.*,
    /* squashed key for matching synonyms */
    replace(replace(replace(b.payer_name_norm,' ',''),'-',''),'_','') as name_key_raw
  from base b
),

/* small in-line synonym map (can move to a seed later) */
synonyms as (
  select * from (
    values
      -- NO INSURANCE variants
      ('NOINSURANCE',                       'NO_INSURANCE'),
      ('NOINSURANC',                        'NO_INSURANCE'),
      -- AETNA family
      ('AETNA',                             'AETNA'),
      ('AETNALIFEINSURANCE',                'AETNA'),
      -- ANTHEM
      ('ANTHEM',                            'ANTHEM'),
      -- CIGNA family
      ('CIGNA',                             'CIGNA'),
      ('CIGNAHEALTH',                       'CIGNA'),
      -- UNITEDHEALTHCARE
      ('UNITEDHEALTHCARE',                  'UNITEDHEALTHCARE'),
      ('UNITEDHEALTH',                      'UNITEDHEALTHCARE'),
      -- BLUE CROSS / BCBS variants
      ('BLUECROSSBLUESHIELD',               'BLUE CROSS BLUE SHIELD'),
      ('BCBS',                              'BLUE CROSS BLUE SHIELD'),
      ('BCBSMT',                            'BLUE CROSS BLUE SHIELD'),
      ('BCBSWAREGENCE',                     'BLUE CROSS BLUE SHIELD'),
      ('REGENCE',                           'BLUE CROSS BLUE SHIELD'),
      -- HUMANA
      ('HUMANA',                            'HUMANA'),
      -- MEDICARE family (collapse parts/state suffixes)
      ('MEDICARE',                          'MEDICARE'),
      ('MEDICAREBMT',                       'MEDICARE'),
      ('MEDICAREB',                         'MEDICARE'),
      -- MEDICAID family (collapse state suffixes)
      ('MEDICAID',                          'MEDICAID'),
      ('MEDICAIDMT',                        'MEDICAID'),
      -- DUAL ELIGIBLE
      ('DUALELIGIBLE',                      'DUAL ELIGIBLE'),
      -- CHAMPVA
      ('CHAMPVA',                           'CHAMPVA'),
      -- UNIVERSITY HEALTH PLANS (keep canonical display)
      ('UNIVERSITYHEALTHPLANS(UT)',         'UNIVERSITY HEALTH PLANS (UT)'),
      ('UNIVERSITYHEALTHPLANSUT',           'UNIVERSITY HEALTH PLANS (UT)')
  ) s(name_key, canonical_name)
),

-- apply synonym map; if no match, fall back to cleaned display
canon as (
  select
    k.src_system,
    k.payer_id,
    k.payer_name_norm,
    k.name_key_raw,

    coalesce(s.canonical_name, k.payer_name_norm) as payer_name_canonical,

    /* special detector for NO_INSURANCE variants */
    case
      when coalesce(s.canonical_name, k.payer_name_norm) = 'NO_INSURANCE' then 1 else 0
    end as is_no_insurance,

    k.src__ingested_ts
  from with_keys k
  left join synonyms s
    on s.name_key = k.name_key_raw
),

-- ============================================================
-- 4) ASSIGN UNIFIED SK
--    - NO_INSURANCE gets a fixed SK
--    - others hash by canonical name so they unify across systems
-- ============================================================
collapsed as (
  select
    case
      when is_no_insurance = 1
        then {{ mkhash(["'PAYER'","'NONE'"]) }}
      else {{ mkhash(["'PAYER_CANON'", "payer_name_canonical"]) }}
    end as payer_sk,

    src_system,
    payer_id,
    payer_name_canonical as payer_name,
    src__ingested_ts
  from canon
)

-- ============================================================
-- 5) FINAL
-- ============================================================
select
  payer_sk,
  src_system,
  payer_id,
  payer_name,
  src__ingested_ts
from collapsed
{{ is_incremental_newer_ts('src__ingested_ts') }}
qualify row_number() over (
  partition by src_system, payer_id
  order by src__ingested_ts desc
) = 1
