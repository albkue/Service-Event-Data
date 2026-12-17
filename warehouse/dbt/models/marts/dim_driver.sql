{{ config(materialized='table') }}

SELECT
    driver_id,
    name AS driver_name,
    phone,
    status AS driver_status,
    rating,
    CASE
        WHEN rating >= 4.8 THEN 'top_rated'
        WHEN rating >= 4.3 THEN 'standard'
        ELSE 'needs_review'
    END AS rating_tier,
    vehicle_type,
    city,
    region,
    longitude,
    latitude,
    created_at,
    updated_at
FROM {{ source('raw_gold', 'stg_drivers') }}
