{{ config(materialized='table') }}

select
    event_id,
    session_id,
    user_id as customer_id,
    order_id,
    restaurant_id,
    campaign_promo_id,
    campaign_name,
    event_name,
    event_timestamp,
    cast(event_timestamp as date) as event_date,
    ingested_at,
    promo_code,
    device_platform,
    app_version,
    city,
    event_properties
    , cast('{{ run_started_at.strftime("%Y-%m-%d %H:%M:%S.%f") }}' as timestamp) as load_time
from {{ ref('int_app_events_enriched') }}
