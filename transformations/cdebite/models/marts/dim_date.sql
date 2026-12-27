{{ config(materialized='table') }}

with observed_dates as (
    select cast(placed_at as date) as date_day from {{ ref('stg_orders') }} where placed_at is not null
    union
    select cast(delivered_at as date) from {{ ref('stg_orders') }} where delivered_at is not null
    union
    select cast(cancelled_at as date) from {{ ref('stg_orders') }} where cancelled_at is not null
    union
    select cast(created_at as date) from {{ ref('stg_order_items') }} where created_at is not null
    union
    select cast(created_at as date) from {{ ref('stg_payments') }} where created_at is not null
    union
    select cast(created_at as date) from {{ ref('stg_support_refunds_disputes') }} where created_at is not null
    union
    select cast(shift_start_ts as date) from {{ ref('stg_courier_shifts_incentives') }} where shift_start_ts is not null
    union
    select cast(start_date as date) from {{ ref('stg_marketing_campaigns_promos') }} where start_date is not null
    union
    select cast(end_date as date) from {{ ref('stg_marketing_campaigns_promos') }} where end_date is not null
    union
    select cast(effective_from as date) from {{ ref('stg_restuarant_commission_contracts') }} where effective_from is not null
    union
    select cast(effective_to as date) from {{ ref('stg_restuarant_commission_contracts') }} where effective_to is not null
    union
    select cast(event_timestamp as date) from {{ ref('stg_app_events') }} where event_timestamp is not null
    union
    select cast(ping_timestamp as date) from {{ ref('stg_driver_gps_pings') }} where ping_timestamp is not null
)
select
    cast(to_char(date_day, 'YYYYMMDD') as integer) as date_key,
    date_day,
    extract(year from date_day) as calendar_year,
    extract(quarter from date_day) as calendar_quarter,
    extract(month from date_day) as calendar_month,
    trim(to_char(date_day, 'Month')) as month_name,
    extract(day from date_day) as day_of_month,
    extract(dow from date_day) as day_of_week_sunday_zero,
    case when extract(dow from date_day) in (0, 6) then true else false end as is_weekend
    , cast('{{ run_started_at.strftime("%Y-%m-%d %H:%M:%S.%f") }}' as timestamp) as load_time
from observed_dates
