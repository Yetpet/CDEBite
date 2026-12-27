{{ config(materialized='table') }}

select
    order_item_id,
    order_id,
    item_name,
    item_category,
    quantity,
    unit_price,
    line_total,
    created_at
    , cast('{{ run_started_at.strftime("%Y-%m-%d %H:%M:%S.%f") }}' as timestamp) as load_time
from {{ ref('stg_order_items') }}
