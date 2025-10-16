-- models/gold/marts/mart_kpi_summary.sql
{{ config(schema='GOLD_MART', alias='MART_KPI_SUMMARY', materialized='view') }}

SELECT
    -- Financial KPIs
    SUM(billed_amount) AS total_billed_amount,
    COUNT(DISTINCT claim_item_sk) AS total_claims,
    AVG(billed_amount) AS avg_billed_amount_per_claim,

    -- Operational KPIs
    AVG(data_pipeline_lag_hours) AS avg_data_pipeline_lag_hours,

    -- Volume KPIs
    COUNT(DISTINCT patient_sk) AS total_unique_patients
FROM
    {{ ref('fact_claim_transactions') }}