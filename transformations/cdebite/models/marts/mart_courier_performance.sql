{{ config(materialized='table') }}

with delivered_orders as (
    select
        courier_id,
        date_trunc('month', delivered_at) as activity_month,
        count(*) as delivered_order_count,
        avg(courier_transit_minutes) as average_transit_minutes
    from {{ ref('fct_orders') }}
    where courier_id is not null and delivered_at is not null
    group by 1, 2
),
shifts as (
    select
        courier_id,
        date_trunc('month', shift_start_ts) as activity_month,
        sum(shift_duration_hours) as shift_hours,
        sum(base_shift_cost) as base_shift_cost,
        avg(peak_bonus_per_order) as average_peak_bonus_per_order_rate
    from {{ ref('fct_courier_shifts') }}
    group by 1, 2
),
activity_keys as (
    select courier_id, activity_month from delivered_orders
    union
    select courier_id, activity_month from shifts
)
select
    k.courier_id,
    c.full_name,
    c.city,
    k.activity_month,
    coalesce(d.delivered_order_count, 0) as delivered_order_count,
    d.average_transit_minutes,
    coalesce(s.shift_hours, 0) as shift_hours,
    coalesce(s.base_shift_cost, 0) as base_shift_cost,
    s.average_peak_bonus_per_order_rate
    , cast('{{ run_started_at.strftime("%Y-%m-%d %H:%M:%S.%f") }}' as timestamp) as load_time
from activity_keys as k
left join delivered_orders as d using (courier_id, activity_month)
left join shifts as s using (courier_id, activity_month)
left join {{ ref('dim_couriers') }} as c using (courier_id)
