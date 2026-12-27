select campaign_promo_id, promo_code, session_month
from {{ ref('mart_marketing_funnel') }}
group by campaign_promo_id, promo_code, session_month
having count(*) > 1
