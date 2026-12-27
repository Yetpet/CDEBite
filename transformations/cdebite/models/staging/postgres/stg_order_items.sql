{{
    config(materialized="view")
}}

select
    order_item_id,
    order_id,
    item_name,
    item_category,
    quantity,
    unit_price,
    line_total,
    created_at
from {{ source('raw_postgres', 'order_items') }}
