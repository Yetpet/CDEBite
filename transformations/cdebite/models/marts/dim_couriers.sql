{{ config(materialized='table') }}

select
    courier_id,
    full_name,
    phone_number,
    city,
    vehicle_type,
    created_at
    , cast('{{ run_started_at.strftime("%Y-%m-%d %H:%M:%S.%f") }}' as timestamp) as load_time
from {{ ref('stg_couriers') }}
