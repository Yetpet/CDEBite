{{
    config(materialized="view")
}}

select
    order_id,
    user_id,
    restaurant_id,
    delivery_latitude,
    delivery_longitude,
    courier_id,
    promo_code,
    order_status,
    subtotal_amount,
    delivery_fee,
    discount_amount,
    total_amount,
    placed_at,
    preparing_at,
    picked_up_at,
    delivered_at,
    cancelled_at,
    updated_at
from {{ source('raw_postgres', 'orders') }}
