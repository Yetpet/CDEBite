{{ config(materialized='view') }}

select
    ticket_id,
    order_id,
    lower(trim(reason)) as reason,
    lower(trim(status)) as refund_status,
    refund_amount,
    created_at,
    case when lower(trim(status)) = 'approved' then refund_amount else 0 end as approved_refund_amount,
    case when lower(trim(status)) = 'pending' then refund_amount else 0 end as pending_refund_amount
from {{ ref('stg_support_refunds_disputes') }}
