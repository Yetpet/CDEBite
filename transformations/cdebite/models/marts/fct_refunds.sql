{{ config(materialized='table') }}

select
    ticket_id,
    order_id,
    reason,
    refund_status,
    refund_amount,
    approved_refund_amount,
    pending_refund_amount,
    created_at
    , cast('{{ run_started_at.strftime("%Y-%m-%d %H:%M:%S.%f") }}' as timestamp) as load_time
from {{ ref('int_refunds_standardised') }}
