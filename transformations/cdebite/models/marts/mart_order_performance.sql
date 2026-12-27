
{{ config(materialized='table') }}

select
    f.order_id,
    f.customer_id,
    f.restaurant_id,
    r.restaurant_name,
    r.city as restaurant_city,
    r.cuisine_type,
    f.courier_id,
    f.order_status,
    f.order_date,
    f.order_to_preparation_minutes,
    f.preparation_minutes,
    f.courier_transit_minutes,
    f.total_amount,
    f.contract_id,
    f.commission_pct,
    f.estimated_commission_amount,
    f.payment_attempt_count,
    f.approved_refund_amount
    , cast('{{ run_started_at.strftime("%Y-%m-%d %H:%M:%S.%f") }}' as timestamp) as load_time
from {{ ref('fct_orders') }} as f
left join {{ ref('dim_restaurants') }} as r
    on f.restaurant_id = r.restaurant_id
