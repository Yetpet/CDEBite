{{ config(materialized='view') }}

select
    order_id,
    count(*) as order_item_line_count,
    sum(quantity) as total_item_quantity,
    sum(line_total) as item_subtotal_amount
from {{ ref('stg_order_items') }}
group by order_id
