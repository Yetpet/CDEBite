select
    order_id,
    subtotal_amount,
    delivery_fee,
    discount_amount,
    total_amount
from {{ ref('stg_orders') }}
where subtotal_amount is not null
  and delivery_fee is not null
  and discount_amount is not null
  and total_amount is not null
  and abs(total_amount - (subtotal_amount + delivery_fee - discount_amount)) > 0.01
