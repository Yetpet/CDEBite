{{
    config(materialized="view")
}}

select
    ticket_id,
    order_id,
    reason,
    refund_amount,
    status,
    created_at
from {{ source('raw_google_drive', 'support_refunds_disputes') }}
