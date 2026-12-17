{{ config(materialized='table') }}

SELECT
    s.event_id,
    s.session_id,
    s.part_id,
    s.class_id,
    TO_CHAR(CAST(s.created_at AT TIME ZONE 'UTC' AS DATE), 'YYYYMMDD')::INTEGER AS date_key,
    s.query_text,
    s.brand_filter,
    s.result_count,
    s.latency_ms,
    (s.part_id IS NOT NULL) AS has_part_click,
    s.created_at,
    s.run_date
FROM {{ source('raw_gold', 'stg_search_events') }} AS s
