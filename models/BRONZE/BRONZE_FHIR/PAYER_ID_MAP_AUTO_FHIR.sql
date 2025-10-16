{{ config(
  schema='BRONZE_FHIR',
  alias='FHIR_PAYER_SK',
  materialized='incremental',
  incremental_strategy='merge',
  unique_key='PAYER_SK',
  on_schema_change='sync_all_columns'
) }}

WITH claim_src AS (
  SELECT raw_resource:"resource" AS r
  FROM {{ ref('fhir_raw_entry') }}
  WHERE resource_type = 'Claim'
),
eob_src AS (
  SELECT raw_resource:"resource" AS r
  FROM {{ ref('fhir_raw_entry') }}
  WHERE resource_type = 'ExplanationOfBenefit'
),

-- Payer names from Claim: insurance[0].coverage.display
claim_names AS (
  SELECT
    UPPER(TRIM(r:"insurance"[0]:"coverage":"display"::string)) AS name_u
  FROM claim_src
  WHERE r:"insurance"[0]:"coverage":"display" IS NOT NULL
),

-- Payer names from EOB: insurer.display
eob_insurer AS (
  SELECT
    UPPER(TRIM(r:"insurer":"display"::string)) AS name_u
  FROM eob_src
  WHERE r:"insurer":"display" IS NOT NULL
),

-- Payer names from EOB: insurance[0].coverage.display
eob_cov_display AS (
  SELECT
    UPPER(TRIM(r:"insurance"[0]:"coverage":"display"::string)) AS name_u
  FROM eob_src
  WHERE r:"insurance"[0]:"coverage":"display" IS NOT NULL
),

-- Payer names from EOB: contained Coverage.payor[0].display
eob_cov_payor AS (
  SELECT
    UPPER(TRIM(cv.value:"payor"[0]:"display"::string)) AS name_u
  FROM eob_src,
       LATERAL FLATTEN(input => r:"contained") cv
  WHERE cv.value:"resourceType"::string = 'Coverage'
    AND cv.value:"payor"[0]:"display" IS NOT NULL
),

u AS (
  SELECT name_u FROM claim_names
  UNION ALL
  SELECT name_u FROM eob_insurer
  UNION ALL
  SELECT name_u FROM eob_cov_display
  UNION ALL
  SELECT name_u FROM eob_cov_payor
),

clean AS (
  SELECT DISTINCT name_u
  FROM u
  WHERE name_u IS NOT NULL AND name_u <> ''
),

final AS (
  SELECT
    {{ mkhash(["'PYR'","'FHIR'", "name_u"]) }}           AS PAYER_SK,
    'FHIR'                                              AS SRC_SYSTEM,
    name_u                                              AS NAME_U,
    INITCAP(REPLACE(name_u,'_',' '))                    AS NAME_NORM,
    CURRENT_TIMESTAMP()::timestamp_ntz                  AS SRC__INGESTED_TS
  FROM clean
)

SELECT * FROM final
{% if is_incremental() %}
WHERE PAYER_SK NOT IN (SELECT PAYER_SK FROM {{ this }})
{% endif %}
