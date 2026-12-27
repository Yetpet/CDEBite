select payment_month, payment_method, observed_attempt_sequence
from {{ ref('mart_payment_performance') }}
group by payment_month, payment_method, observed_attempt_sequence
having count(*) > 1
