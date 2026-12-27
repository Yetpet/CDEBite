{{
    config(materialized="view")
}}

select
    user_id,
    full_name,
    email,
    phone_number,
    city,
    signup_at,
    account_status,
    updated_at
from {{ source('raw_postgres', 'users') }}
