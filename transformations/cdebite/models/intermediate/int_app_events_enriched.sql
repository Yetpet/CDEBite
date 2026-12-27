{{ config(materialized='view') }}

with campaign_matches as (
    select
        e.event_id,
        c.campaign_promo_id,
        c.campaign_name,
        c.discount_type,
        c.discount_value,
        c.min_order_subtotal,
        row_number() over (
            partition by e.event_id
            order by c.campaign_promo_id
        ) as campaign_rank
    from {{ ref('stg_app_events') }} as e
    left join {{ ref('stg_marketing_campaigns_promos') }} as c
      on upper(trim(e.promo_code)) = upper(trim(c.promo_code))
     and cast(e.event_timestamp as date) between cast(c.start_date as date) and cast(c.end_date as date)
     and (c.target_city is null or lower(trim(e.city)) = lower(trim(c.target_city)))
)
select
    e.event_id,
    e.session_id,
    e.user_id,
    e.order_id,
    e.restaurant_id,
    lower(trim(e.event_name)) as event_name,
    e.event_timestamp,
    e.ingested_at,
    upper(trim(e.promo_code)) as promo_code,
    e.device_platform,
    e.app_version,
    e.city,
    e.event_properties,
    cm.campaign_promo_id,
    cm.campaign_name,
    cm.discount_type,
    cm.discount_value,
    cm.min_order_subtotal
from {{ ref('stg_app_events') }} as e
left join campaign_matches as cm
  on e.event_id = cm.event_id
 and cm.campaign_rank = 1
