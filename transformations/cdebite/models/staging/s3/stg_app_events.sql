{{
    config(materialized="view")
}}

select
    event_id,
    session_id,
    user_id,
    order_id,
    restaurant_id,
    event_name,
    event_timestamp,
    ingested_at,
    promo_code,
    device_platform,
    app_version,
    city,
    event_properties
from {{ source('raw_s3', 'app_events') }}
