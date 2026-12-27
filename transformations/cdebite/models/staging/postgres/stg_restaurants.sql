{{
    config(materialized="view")
}}

select
    restaurant_id,
    restaurant_name,
    cuisine_type,
    city,
    street_address,
    latitude,
    longitude,
    avg_prep_time_mins,
    is_active,
    created_at,
    updated_at
from {{ source('raw_postgres', 'restaurants') }}
