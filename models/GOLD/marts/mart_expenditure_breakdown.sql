-- models/gold/marts/mart_expenditure_breakdown.sql
{{ config(
  schema='GOLD_MART',
  alias='MART_EXPENDITURE_BREAKDOWN',
  materialized='table'
) }}

-- This CTE joins all the necessary tables together first, starting from the fact table
WITH base_data AS (
    SELECT
        f.claim_item_sk,
        f.billed_amount,
        f.payer_sk,
        f.patient_sk,
        f.provider_sk,
        f.primary_diagnosis_sk,
        p.payer_name,
        pat.age_band,
        ci.product_system,
        d.service_code_description
    FROM {{ ref('fact_claim_transactions') }} f
    -- Join to get the product_system for service categorization
    JOIN {{ ref('silver_claim_item') }} ci
        ON f.claim_item_sk = ci.record_sk
    -- Use LEFT JOINs to ensure no rows are dropped if a dimension key is unknown
    LEFT JOIN {{ ref('dim_payer') }} p
        ON f.payer_sk = p.payer_sk
    LEFT JOIN {{ ref('dim_patient') }} pat
        ON f.patient_sk = pat.patient_sk
    LEFT JOIN {{ ref('dim_service_codes') }} d
        ON f.primary_diagnosis_sk = d.service_code_sk
),

-- This CTE uses a CASE statement to clean the diagnosis names
cleaned_data AS (
    SELECT
        *,
        CASE
            -- Map raw text names first
            WHEN service_code_description LIKE 'Medication review due%' THEN 'Administrative Review'
            WHEN service_code_description LIKE 'Non- mall cell carcinoma%' THEN 'Lung Cancer (Stage 1)'
            WHEN service_code_description = 'Normal pregnancy' THEN 'Pregnancy'
            WHEN service_code_description LIKE 'Sep i%' THEN 'Sepsis'
            -- Then map the raw SNOMED codes
            WHEN service_code_description = '314529007' THEN 'Administrative Review'
            WHEN service_code_description = '419199007' THEN 'Lung Cancer (Stage 1)'
            WHEN service_code_description = '424132000' THEN 'Pregnancy'
            WHEN service_code_description = '72892002' THEN 'Abdominal Pain'
            WHEN service_code_description = '91302008' THEN 'Sepsis'
            ELSE service_code_description
        END AS clean_diagnosis_group
    FROM base_data
),

-- This CTE identifies the top 5 of the CLEANED diagnosis names for the donut chart
top_diagnoses AS (
    SELECT
        clean_diagnosis_group
    FROM cleaned_data
    WHERE clean_diagnosis_group IS NOT NULL AND clean_diagnosis_group != 'Other Diagnoses'
    GROUP BY 1
    ORDER BY SUM(billed_amount) DESC
    LIMIT 5
)

-- Final SELECT statement to assemble the mart
SELECT
    cd.claim_item_sk,
    cd.billed_amount,
    cd.payer_sk,
    -- Use COALESCE for robustness in case of nulls from the LEFT JOINs
    COALESCE(cd.payer_name, 'Unknown Payer') AS payer_name,
    cd.age_band,
    cd.provider_sk,

    -- Final grouping logic for the diagnosis donut chart
    CASE
        WHEN cd.clean_diagnosis_group IN (SELECT clean_diagnosis_group FROM top_diagnoses)
        THEN cd.clean_diagnosis_group
        ELSE 'Other Diagnoses'
    END AS diagnosis_group,

    -- Intelligent, two-tiered Service Category Mapping
    CASE
        -- 1. Primary logic based on the reliable product_system
        WHEN cd.product_system = 'HTTP://SNOMED.INFO/SCT' THEN 'Procedure'
        WHEN cd.product_system = 'HTTP://WWW.NLM.NIH.GOV/RESEARCH/UMLS/RXNORM' THEN 'Medication'
        WHEN cd.product_system = 'HTTP://LOINC.ORG' THEN 'Lab / Observation'
        WHEN cd.product_system = 'HTTP://HL7.ORG/FHIR/SID/CVX' THEN 'Immunization'

        -- 2. Secondary (fallback) logic based on the cleaned diagnosis group
        WHEN cd.clean_diagnosis_group = 'Administrative Review' THEN 'Administrative'
        WHEN cd.clean_diagnosis_group = 'Lung Cancer (Stage 1)' THEN 'Oncology Services'
        WHEN cd.clean_diagnosis_group = 'Pregnancy' THEN 'Maternity Services'
        WHEN cd.clean_diagnosis_group = 'Sepsis' THEN 'Inpatient Services'
        WHEN cd.clean_diagnosis_group = 'Abdominal Pain' THEN 'Evaluation & Management'

        -- 3. Final fallback if no match is found
        ELSE 'Other Services'
    END AS service_category

FROM cleaned_data cd