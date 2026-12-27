{{ config(materialized='table') }}

select
    campaign_promo_id,
    campaign_name,
    upper(trim(promo_code)) as promo_code,
    lower(trim(discount_type)) as discount_type,
    discount_value,
    min_order_subtotal,
    cast(start_date as date) as start_date,
    cast(end_date as date) as end_date,
    target_city
    , cast('{{ run_started_at.strftime("%Y-%m-%d %H:%M:%S.%f") }}' as timestamp) as load_time
from {{ ref('stg_marketing_campaigns_promos') }}
