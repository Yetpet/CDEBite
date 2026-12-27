{{
    config(materialized="view")
}}

select
    shift_id,
    courier_id,
    city,
    vehicle_type,
    shift_start_ts,
    shift_end_ts,
    base_hourly_rate,
    peak_bonus_per_order
from {{ source('raw_google_drive', 'courier_shifts_incentives') }}
