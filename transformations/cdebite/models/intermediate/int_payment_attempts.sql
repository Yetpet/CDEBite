{{ config(materialized='view') }}

with sequenced as (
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
        updated_at,
        row_number() over (
            partition by order_id
            order by attempt_number, created_at, payment_id
        ) as observed_attempt_sequence
    from {{ ref('stg_payments') }}
)
select
    *,
    case when lower(payment_status) = 'succeeded' then true else false end as is_successful_attempt,
    case when observed_attempt_sequence > 1 then true else false end as is_retry_attempt
from sequenced
