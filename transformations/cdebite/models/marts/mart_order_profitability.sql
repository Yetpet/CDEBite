{{ config(materialized='table') }}

select
    order_id,
    order_date,
    customer_id,
    restaurant_id,
    courier_id,
    order_status,
    subtotal_amount,
    delivery_fee,
    discount_amount,
    total_amount,
    contract_id,
    commission_pct,
    estimated_commission_amount,
    approved_refund_amount,
    pending_refund_amount,
    estimated_delivery_and_commission_less_approved_refunds,
    payment_attempt_count,
    retry_recovered
    , cast('{{ run_started_at.strftime("%Y-%m-%d %H:%M:%S.%f") }}' as timestamp) as load_time
from {{ ref('fct_orders') }}
