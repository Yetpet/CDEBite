{{ config(materialized='table') }}

select
    payment_id,
    order_id,
    payment_method,
    payment_status,
    amount,
    currency,
    provider_txn_ref,
    attempt_number,
    observed_attempt_sequence,
    is_successful_attempt,
    is_retry_attempt,
    created_at,
    updated_at
    , cast('{{ run_started_at.strftime("%Y-%m-%d %H:%M:%S.%f") }}' as timestamp) as load_time
from {{ ref('int_payment_attempts') }}
