-- models/gold/dims/dim_patient.sql
{{ config(
  schema='GOLD_DIM',
  alias='DIM_PATIENT',
  materialized='table'
) }}

SELECT
  person_sk AS patient_sk,
  src_patient_id,
  first_name_norm AS first_name,
  last_name_norm AS last_name,
  dob,
  -- Calculate patient's current age as of today.
  DATEDIFF(YEAR, dob, CURRENT_DATE()) AS patient_age,
  gender,
  zip5,
  -- Age banding for cohort analysis, useful in dashboards
  CASE
    WHEN patient_age <= 17 THEN '0-17 (Pediatric)'
    WHEN patient_age BETWEEN 18 AND 44 THEN '18-44 (Adult)'
    WHEN patient_age BETWEEN 45 AND 64 THEN '45-64 (Middle Age)'
    WHEN patient_age >= 65 THEN '65+ (Senior)'
    ELSE 'Unknown'
  END AS age_band
FROM
  {{ ref('patient_xwalk') }}
QUALIFY
  -- Get the most recent patient record for each unique person SK
  ROW_NUMBER() OVER (PARTITION BY person_sk ORDER BY src__ingested_ts DESC) = 1