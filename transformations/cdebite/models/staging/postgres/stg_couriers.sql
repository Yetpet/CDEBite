{{
    config(materialized="view")
}}

select
    courier_id,
    full_name,
    phone_number,
    city,
    vehicle_type,
    created_at
from {{ source('raw_postgres', 'couriers') }}
