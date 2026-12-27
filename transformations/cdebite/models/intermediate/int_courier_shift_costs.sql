{{ config(materialized='view') }}

select
    shift_id,
    courier_id,
    city,
    vehicle_type,
    shift_start_ts,
    shift_end_ts,
    base_hourly_rate,
    peak_bonus_per_order,
    datediff(second, shift_start_ts, shift_end_ts) / 3600.0 as shift_duration_hours,
    (datediff(second, shift_start_ts, shift_end_ts) / 3600.0) * base_hourly_rate as base_shift_cost
from {{ ref('stg_courier_shifts_incentives') }}
