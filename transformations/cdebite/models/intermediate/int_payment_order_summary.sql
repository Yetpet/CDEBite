
{{ config(materialized='view') }}

with attempts as (
    select * from {{ ref('int_payment_attempts') }}
),

first_attempt as (
    select
        order_id,
        payment_status as first_attempt_status
    from attempts
    where observed_attempt_sequence = 1
),

ranked_last_attempt as (
    select
        order_id,
        payment_status,
        row_number() over (
            partition by order_id
            order by observed_attempt_sequence desc
        ) as attempt_rank
    from attempts
),

last_attempt as (
    select
        order_id,
        payment_status as final_attempt_status
    from ranked_last_attempt
    where attempt_rank = 1
),

summary as (
    select
        order_id,
        count(*) as payment_attempt_count,
        sum(case when is_successful_attempt then 1 else 0 end) as successful_attempt_count,
        sum(case when not is_successful_attempt then 1 else 0 end) as failed_attempt_count,
        min(created_at) as first_payment_attempt_at,
        max(created_at) as last_payment_attempt_at,
        max(
            case
                when observed_attempt_sequence > 1
                 and is_successful_attempt
                then 1 else 0
            end
        ) as has_successful_retry
    from attempts
    group by order_id
)

select
    summary.*,
    first_attempt.first_attempt_status,
    last_attempt.final_attempt_status,
    case
        when lower(first_attempt.first_attempt_status) = 'failed'
         and summary.has_successful_retry = 1
        then true
        else false
    end as retry_recovered
from summary
left join first_attempt using (order_id)
left join last_attempt using (order_id)
