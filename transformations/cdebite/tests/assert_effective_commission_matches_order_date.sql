select
    f.order_id,
    f.contract_id,
    f.placed_at,
    c.effective_from,
    c.effective_to
from {{ ref('fct_orders') }} as f
join {{ ref('dim_restaurant_commission_contracts') }} as c
  on f.contract_id = c.contract_id
where cast(f.placed_at as date) < cast(c.effective_from as date)
   or (c.effective_to is not null and cast(f.placed_at as date) > cast(c.effective_to as date))
