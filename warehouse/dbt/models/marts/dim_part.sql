{{ config(materialized='table') }}

SELECT
    part_id,
    sku,
    name AS part_name,
    brand,
    class_id,
    COALESCE(class_name, class_id) AS class_name,
    unit_price,
    stock_qty,
    warranty_months,
    (stock_qty > 0) AS in_stock,
    created_at,
    updated_at
FROM {{ source('raw_gold', 'stg_parts') }}
