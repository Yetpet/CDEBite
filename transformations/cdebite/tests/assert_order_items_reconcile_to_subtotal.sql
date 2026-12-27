select
    o.order_id,
    o.subtotal_amount,
    i.item_subtotal_amount
from {{ ref('stg_orders') }} as o
join {{ ref('int_order_items_aggregated') }} as i using (order_id)
where o.subtotal_amount is not null
  and i.item_subtotal_amount is not null
  and abs(o.subtotal_amount - i.item_subtotal_amount) > 0.01
