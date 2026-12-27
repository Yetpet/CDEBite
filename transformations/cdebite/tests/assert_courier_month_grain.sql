select courier_id, activity_month
from {{ ref('mart_courier_performance') }}
group by courier_id, activity_month
having count(*) > 1
