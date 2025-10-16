-- models/gold/marts/martfinancialbydiagnosis.sql
{{ config(
  schema='GOLD_MART',
  alias='MART_FINANCIAL_BY_DIAGNOSIS',
  materialized='view'
) }}

-- CTE to map the purely numeric codes to a readable description.
-- These are assumed SNOMED CT codes based on the format.
WITH CODE_LOOKUP AS (
    SELECT '702927004' AS raw_description, 'Finding Related to Clinical History' AS description_clean
    UNION ALL SELECT '5602001', 'Congenital Anomaly of Lung'
    UNION ALL SELECT '1871000124103', 'Suspected COVID-19'
    UNION ALL SELECT '36971009', 'Chronic Obstructive Pulmonary Disease'
    UNION ALL SELECT '50849002', 'Painful Respiration'
    UNION ALL SELECT '185347001', 'History of Immunization'
    UNION ALL SELECT '75498004', 'Mental Health Disorder'
    UNION ALL SELECT '410620009', 'Sepsis Due to Bacterial Agent'
    UNION ALL SELECT '48724000', 'History of Adverse Reaction'
    UNION ALL SELECT '840539006', 'Acute Respiratory Disease'
    UNION ALL SELECT '195967001', 'Viral Infection'
    UNION ALL SELECT '735029006', 'Influenza'
    UNION ALL SELECT '301011002', 'Disorder of Musculoskeletal System'
    UNION ALL SELECT '263102004', 'History of Smoking'
    UNION ALL SELECT '162673000', 'Maternal Complication of Pregnancy'
    UNION ALL SELECT '442571000124108', 'Disorder of Lipid Metabolism'
    UNION ALL SELECT '312608009', 'History of Procedure'
    UNION ALL SELECT '389095005', 'Finding Related to Social Context'
    UNION ALL SELECT '36923009', 'Disorder of Adrenal Gland'
    UNION ALL SELECT '370143000', 'Finding Related to Family History'
    UNION ALL SELECT '3718001', 'Malignant Tumor of Skin'
    UNION ALL SELECT '62106007', 'Finding of Joint Structure'
    UNION ALL SELECT '762952008', 'Asthma'
    UNION ALL SELECT '367498001', 'Disorder of Gallbladder'
    UNION ALL SELECT '275978004', 'Fracture of Vertebra'
    UNION ALL SELECT '185349003', 'History of Allergy'
    UNION ALL SELECT '128188000', 'Disorder of Endocrine System'
    UNION ALL SELECT '169762003', 'Drug Dependence'
    UNION ALL SELECT '22298006', 'Allergy to Pollen'
    UNION ALL SELECT '4557003', 'Disorder of Thyroid'
    UNION ALL SELECT '102263004', 'Headache'
    -- Note: This is an assumed and generic mapping for demonstration purposes.
    -- In a real-world scenario, you MUST use official code definitions.
),

CLEAN_DIAGNOSIS_DESCRIPTION AS (
    SELECT
        s.service_code_sk,
        s.service_code_description AS diagnosis_description_raw,
        
        -- Identify if the description is a purely numeric code
        CASE 
            WHEN l.description_clean IS NOT NULL THEN TRUE
            ELSE FALSE
        END AS is_mapped_code,
        
        -- Use the mapped code description if available, otherwise proceed with text cleaning
        CASE 
            -- 1. Use the pre-mapped clean description for codes
            WHEN l.description_clean IS NOT NULL THEN l.description_clean
            
            -- 2. Apply cleaning steps for all other text descriptions
            ELSE
                INITCAP(
                    TRIM(
                        REPLACE(
                            REPLACE(
                                REPLACE(
                                    REPLACE(
                                        REPLACE(
                                            REPLACE(
                                                REPLACE(
                                                    REPLACE(
                                                        REPLACE(
                                                            REPLACE(
                                                                REPLACE(
                                                                    -- Remove the parenthetical classification (e.g., '(di order)') and surrounding whitespace
                                                                    REGEXP_REPLACE(LOWER(s.service_code_description), '\\s*\\([^)]+\\)\\s*$', '')
                                                                , ' i ', 'si') -- Sep i,  i,  i, Acute non-ST  egment
                                                            , ' abu e', ' abuse') -- Dependent drug abu e
                                                        , ' di ea e', ' disease') -- Chronic kidney di ea e
                                                    , ' conge tive', ' congestive') -- Chronic conge tive heart failure
                                                , ' obe ity', ' obesity') -- Body ma  index 30+ - obe ity
                                            , '  egment', ' segment') -- Fix for  egment
                                        , '  inu iti ', ' sinusitis ') -- Chronic  inu iti
                                    , ' hi tory ', ' history ') -- Hi tory of tubal ligation
                                , ' ob tructive  leep apnea ', ' obstructive sleep apnea ') -- Ob tructive  leep
                            , ' Homele ', ' Homeless ') -- Correct Homele
                        , ' Part-time employment ', ' Part-time Employment ') -- Correct Part-time employment
                    )
                )
        END AS diagnosis_description_clean
        
    FROM
        {{ ref('dim_service_codes') }} s
    LEFT JOIN CODE_LOOKUP l
        ON s.service_code_description = l.raw_description -- Join based on the raw text (which is the code number)
    WHERE
        s.code_type = 'DIAGNOSIS'
)

SELECT
    f.payer_sk,
    f.primary_diagnosis_sk,
    -- Use the final cleaned description
    d.diagnosis_description_clean AS diagnosis_description,
    SUM(f.billed_amount) AS total_billed_amount,
    COUNT(DISTINCT f.claim_item_sk) AS number_of_claims
FROM
    {{ ref('fact_claim_transactions') }} f
JOIN CLEAN_DIAGNOSIS_DESCRIPTION d
    ON f.primary_diagnosis_sk = d.service_code_sk
GROUP BY
    1, 2, 3