{{ config(materialized='view') }}

select
    order_id,
    count(*) as refund_ticket_count,
    sum(approved_refund_amount) as approved_refund_amount,
    sum(pending_refund_amount) as pending_refund_amount,
    sum(case when refund_status not in ('approved', 'pending') then 1 else 0 end) as other_status_ticket_count
from {{ ref('int_refunds_standardised') }}
group by order_id
