{{ config(materialized='table') }}

select
    o.order_id,
    o.user_id as customer_id,
    o.restaurant_id,
    o.courier_id,
    o.promo_code,
    cast(o.placed_at as date) as order_date,
    cast(o.delivered_at as date) as delivery_date,
    cast(o.cancelled_at as date) as cancellation_date,
    o.order_status,
    o.placed_at,
    o.preparing_at,
    o.picked_up_at,
    o.delivered_at,
    o.cancelled_at,
    o.subtotal_amount,
    o.delivery_fee,
    o.discount_amount,
    o.total_amount,
    i.order_item_line_count,
    i.total_item_quantity,
    i.item_subtotal_amount,
    p.payment_attempt_count,
    p.successful_attempt_count,
    p.failed_attempt_count,
    p.first_attempt_status,
    p.final_attempt_status,
    p.retry_recovered,
    r.refund_ticket_count,
    r.approved_refund_amount,
    r.pending_refund_amount,
    c.contract_id,
    c.commission_pct,
    o.subtotal_amount * c.commission_pct / 100.0 as estimated_commission_amount,
    (o.delivery_fee + (o.subtotal_amount * c.commission_pct / 100.0)
        - coalesce(r.approved_refund_amount, 0)) as estimated_delivery_and_commission_less_approved_refunds,
    case when o.delivered_at is not null and o.picked_up_at is not null
        then datediff(second, o.picked_up_at, o.delivered_at) / 60.0 end as courier_transit_minutes,
    case when o.preparing_at is not null and o.placed_at is not null
        then datediff(second, o.placed_at, o.preparing_at) / 60.0 end as order_to_preparation_minutes,
    case when o.preparing_at is not null and o.picked_up_at is not null
        then datediff(second, o.preparing_at, o.picked_up_at) / 60.0 end as preparation_minutes
    , cast('{{ run_started_at.strftime("%Y-%m-%d %H:%M:%S.%f") }}' as timestamp) as load_time
from {{ ref('stg_orders') }} as o
left join {{ ref('int_order_items_aggregated') }} as i on o.order_id = i.order_id
left join {{ ref('int_payment_order_summary') }} as p on o.order_id = p.order_id
left join {{ ref('int_order_refund_summary') }} as r on o.order_id = r.order_id
left join {{ ref('int_order_commission_contracts') }} as c on o.order_id = c.order_id
