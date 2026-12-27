{{ config(materialized='table') }}

select
    user_id as customer_id,
    full_name,
    lower(trim(email)) as email,
    phone_number,
    city,
    account_status,
    signup_at,
    updated_at
    , cast('{{ run_started_at.strftime("%Y-%m-%d %H:%M:%S.%f") }}' as timestamp) as load_time
from {{ ref('stg_users') }}
