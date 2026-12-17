{{ config(materialized='table') }}

WITH all_dates AS (
    SELECT DISTINCT CAST(created_at AT TIME ZONE 'UTC' AS DATE) AS full_date
    FROM {{ source('raw_gold', 'stg_service_requests') }}
    UNION
    SELECT DISTINCT CAST(created_at AT TIME ZONE 'UTC' AS DATE) AS full_date
    FROM {{ source('raw_gold', 'stg_search_events') }}
)

SELECT
    TO_CHAR(full_date, 'YYYYMMDD')::INTEGER AS date_key,
    full_date,
    EXTRACT(YEAR FROM full_date)::INTEGER AS year,
    EXTRACT(QUARTER FROM full_date)::INTEGER AS quarter,
    EXTRACT(MONTH FROM full_date)::INTEGER AS month,
    EXTRACT(DAY FROM full_date)::INTEGER AS day_of_month,
    EXTRACT(ISODOW FROM full_date)::INTEGER AS day_of_week,
    (EXTRACT(ISODOW FROM full_date) IN (6, 7)) AS is_weekend
FROM all_dates
WHERE full_date IS NOT NULL
