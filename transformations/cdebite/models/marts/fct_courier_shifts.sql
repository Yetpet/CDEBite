{{ config(materialized='table') }}

select
    shift_id,
    courier_id,
    city,
    vehicle_type,
    shift_start_ts,
    shift_end_ts,
    cast(shift_start_ts as date) as shift_date,
    shift_duration_hours,
    base_hourly_rate,
    base_shift_cost,
    peak_bonus_per_order
    , cast('{{ run_started_at.strftime("%Y-%m-%d %H:%M:%S.%f") }}' as timestamp) as load_time
from {{ ref('int_courier_shift_costs') }}
