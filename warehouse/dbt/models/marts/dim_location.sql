{{ config(materialized='table') }}

WITH all_locations AS (
    SELECT
        COALESCE(city, 'Unknown') AS city,
        COALESCE(region, 'Unknown') AS region,
        longitude,
        latitude
    FROM {{ source('raw_gold', 'stg_service_requests') }}
    UNION ALL
    SELECT
        COALESCE(city, 'Unknown') AS city,
        COALESCE(region, 'Unknown') AS region,
        longitude,
        latitude
    FROM {{ source('raw_gold', 'stg_drivers') }}
)

SELECT
    MD5(LOWER(TRIM(city)) || '|' || LOWER(TRIM(region))) AS location_key,
    city,
    region,
    AVG(longitude) AS avg_longitude,
    AVG(latitude) AS avg_latitude
FROM all_locations
GROUP BY city, region
