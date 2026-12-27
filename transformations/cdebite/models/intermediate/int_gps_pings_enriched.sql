{{ config(materialized='view') }}

select
    ping_id,
    courier_id,
    order_id,
    ping_timestamp,
    received_at,
    datediff(second, ping_timestamp, received_at) as ingestion_latency_seconds,
    latitude,
    longitude,
    speed_kmh,
    heading_deg,
    accuracy_m,
    courier_status,
    battery_pct,
    cast(ping_timestamp as date) as ping_date,
    case
        when latitude between -90 and 90 and longitude between -180 and 180
        then true else false
    end as has_valid_coordinates
from {{ ref('stg_driver_gps_pings') }}
