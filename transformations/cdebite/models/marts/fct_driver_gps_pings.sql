{{ config(materialized='table') }}

select
    ping_id,
    courier_id,
    order_id,
    ping_timestamp,
    ping_date,
    received_at,
    ingestion_latency_seconds,
    latitude,
    longitude,
    speed_kmh,
    heading_deg,
    accuracy_m,
    courier_status,
    battery_pct,
    has_valid_coordinates
    , cast('{{ run_started_at.strftime("%Y-%m-%d %H:%M:%S.%f") }}' as timestamp) as load_time
from {{ ref('int_gps_pings_enriched') }}
