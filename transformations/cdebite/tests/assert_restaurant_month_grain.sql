select restaurant_id, order_month
from {{ ref('mart_restaurant_performance') }}
group by restaurant_id, order_month
having count(*) > 1
