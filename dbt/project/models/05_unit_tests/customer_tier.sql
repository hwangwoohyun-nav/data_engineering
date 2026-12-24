{{ config(materialized='table') }}

with paid as (
    select customer_id, sum(amount) as total_paid
    from {{ ref('orders') }}
    where status = 'paid'
    group by customer_id
)
select
    customer_id,
    total_paid,
    case
        when total_paid >= 300 then 'gold'
        when total_paid >= 100 then 'silver'
        else 'bronze'
    end as tier
from paid
