{{
    config(materialized="view")
}}

select
    payment_id,
    order_id,
    payment_method,
    payment_status,
    amount,
    currency,
    provider_txn_ref,
    attempt_number,
    created_at,
    updated_at
from {{ source('raw_postgres', 'payments') }}
