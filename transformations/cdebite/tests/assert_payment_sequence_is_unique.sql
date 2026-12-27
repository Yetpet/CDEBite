select order_id, observed_attempt_sequence
from {{ ref('int_payment_attempts') }}
group by order_id, observed_attempt_sequence
having observed_attempt_sequence < 1 or count(*) > 1
