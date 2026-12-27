{{ config(materialized='view') }}

with session_activity as (
    select
        session_id,
        case when count(distinct user_id) = 1 then max(user_id) end as user_id,
        count(distinct user_id) as session_user_count,
        min(event_timestamp) as session_started_at,
        max(case when event_name = 'app_opened' then 1 else 0 end) as reached_app_opened,
        max(case when event_name = 'restaurant_viewed' then 1 else 0 end) as reached_restaurant_viewed,
        max(case when event_name = 'item_added' then 1 else 0 end) as reached_item_added,
        max(case when event_name = 'checkout_started' then 1 else 0 end) as reached_checkout_started,
        max(case when event_name = 'order_placed' then 1 else 0 end) as reached_order_placed,
        count(*) as event_count
    from {{ ref('int_app_events_enriched') }}
    where session_id is not null
    group by session_id
),
session_campaign as (
    select session_id, campaign_promo_id, promo_code
    from {{ ref('int_app_events_enriched') }}
    where session_id is not null
      and campaign_promo_id is not null
    qualify row_number() over (
        partition by session_id
        order by event_timestamp, event_id
    ) = 1
)
select
    a.*,
    c.campaign_promo_id,
    c.promo_code
from session_activity as a
left join session_campaign as c using (session_id)
