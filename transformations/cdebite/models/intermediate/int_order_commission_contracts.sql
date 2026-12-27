{{ config(materialized='view') }}

with candidates as (
    select
        o.order_id,
        c.contract_id,
        c.commission_pct,
        c.onboarding_fee,
        row_number() over (
            partition by o.order_id
            order by c.effective_from desc, c.contract_id
        ) as contract_match_rank
    from {{ ref('stg_orders') }} as o
    left join {{ ref('stg_restuarant_commission_contracts') }} as c
      on o.restaurant_id = c.restaurant_id
     and cast(o.placed_at as date) >= cast(c.effective_from as date)
     and (c.effective_to is null or cast(o.placed_at as date) <= cast(c.effective_to as date))
)
select order_id, contract_id, commission_pct, onboarding_fee
from candidates
where contract_match_rank = 1
