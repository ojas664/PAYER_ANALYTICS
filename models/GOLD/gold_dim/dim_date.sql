-- models/gold/dims/dim_date.sql
{{ config(
  schema='GOLD_DIM',
  alias='DIM_DATE',
  materialized='table'
) }}

WITH date_spine AS (
  SELECT
    DATEADD(DAY, SEQ4(), '1980-01-01'::DATE) AS date_day
  FROM
    TABLE(GENERATOR(ROWCOUNT => (365 * 60))) -- Generate 60 years of dates
)

SELECT
  TO_VARCHAR(date_day, 'YYYYMMDD')::INT AS dim_date_sk, -- Surrogate Key e.g., 20251012
  date_day,
  EXTRACT(YEAR FROM date_day) AS year,
  EXTRACT(QUARTER FROM date_day) AS quarter,
  EXTRACT(MONTH FROM date_day) AS month,
  EXTRACT(DAY FROM date_day) AS day,
  EXTRACT(DAYOFWEEK FROM date_day) AS day_of_week,
  EXTRACT(DAYOFYEAR FROM date_day) AS day_of_year,
  TO_VARCHAR(date_day, 'YYYY-MM') AS year_month,
  -- **NEW SORTING COLUMN:** Create a numeric key for the month (e.g., 202510)
  (EXTRACT(YEAR FROM date_day) * 100 + EXTRACT(MONTH FROM date_day))::INT AS year_month_sort_key,
  TO_VARCHAR(date_day, 'Month') AS month_name,
  TO_VARCHAR(date_day, 'Day') AS day_name,
  'Q' || EXTRACT(QUARTER FROM date_day) AS quarter_name
FROM
  date_spine
WHERE
  date_day <= '2040-12-31'::DATE
ORDER BY
  date_day