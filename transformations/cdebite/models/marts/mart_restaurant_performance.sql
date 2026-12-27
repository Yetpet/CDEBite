{{ config(materialized='table') }}

select
    restaurant_id,
    restaurant_name,
    restaurant_city,
    cuisine_type,
    date_trunc('month', order_date) as order_month,
    count(*) as order_count,
    sum(case when order_status = 'delivered' then 1 else 0 end) as delivered_order_count,
    sum(case when order_status = 'cancelled' then 1 else 0 end) as cancelled_order_count,
    sum(total_amount) as total_order_amount_all_statuses,
    sum(case when order_status = 'delivered' then total_amount else 0 end) as delivered_order_amount,
    sum(estimated_commission_amount) as estimated_commission_amount,
    sum(approved_refund_amount) as approved_refund_amount
    , cast('{{ run_started_at.strftime("%Y-%m-%d %H:%M:%S.%f") }}' as timestamp) as load_time
from {{ ref('mart_order_performance') }}
group by 1, 2, 3, 4, 5
