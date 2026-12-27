{{ config(materialized='table') }}

select
    campaign_promo_id,
    promo_code,
    date_trunc('month', session_started_at) as session_month,
    count(*) as session_count,
    sum(reached_app_opened) as sessions_app_opened,
    sum(reached_restaurant_viewed) as sessions_restaurant_viewed,
    sum(reached_item_added) as sessions_item_added,
    sum(reached_checkout_started) as sessions_checkout_started,
    sum(reached_order_placed) as sessions_order_placed,
    sum(reached_order_placed)::double precision / nullif(sum(reached_app_opened), 0) as app_to_order_conversion_rate
    , cast('{{ run_started_at.strftime("%Y-%m-%d %H:%M:%S.%f") }}' as timestamp) as load_time
from {{ ref('int_session_funnel') }}
group by 1, 2, 3
