{{ config(materialized='table') }}

select
    date_trunc('month', created_at) as payment_month,
    payment_method,
    observed_attempt_sequence,
    count(*) as attempt_count,
    sum(case when is_successful_attempt then 1 else 0 end) as successful_attempt_count,
    sum(case when is_successful_attempt then 0 else 1 end) as failed_attempt_count,
    sum(case when is_successful_attempt then 1.0 else 0.0 end) / nullif(count(*), 0) as attempt_success_rate
    , cast('{{ run_started_at.strftime("%Y-%m-%d %H:%M:%S.%f") }}' as timestamp) as load_time
from {{ ref('fct_payment_attempts') }}
group by 1, 2, 3
