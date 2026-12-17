{{ config(materialized='table') }}

SELECT
    r.request_id,
    r.customer_id,
    r.driver_id,
    r.primary_part_id AS part_id,
    TO_CHAR(CAST(r.created_at AT TIME ZONE 'UTC' AS DATE), 'YYYYMMDD')::INTEGER AS date_key,
    MD5(
        LOWER(TRIM(COALESCE(r.city, 'Unknown')))
        || '|'
        || LOWER(TRIM(COALESCE(r.region, 'Unknown')))
    ) AS location_key,
    r.vehicle_make,
    r.vehicle_model,
    r.vehicle_year,
    r.issue_type,
    r.status,
    r.priority,
    r.part_count,
    r.response_time_sec,
    r.estimated_cost,
    (r.status = 'completed') AS is_completed,
    r.created_at,
    r.updated_at,
    r.run_date
FROM {{ source('raw_gold', 'stg_service_requests') }} AS r
