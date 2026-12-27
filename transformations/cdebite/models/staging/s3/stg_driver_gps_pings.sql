{{
    config(materialized="view")
}}

select
    ping_id,
    courier_id,
    order_id,
    ping_timestamp,
    received_at,
    latitude,
    longitude,
    speed_kmh,
    heading_deg,
    accuracy_m,
    courier_status,
    battery_pct
from {{ source('raw_s3', 'driver_gps_pings') }}
