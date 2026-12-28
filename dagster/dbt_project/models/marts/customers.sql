{{ config(tags=['daily']) }}
select c.customer_id, c.name,
       count(o.order_id) as order_count,
       coalesce(sum(case when o.status = 'paid' then o.amount end), 0) as paid_amount
from {{ ref('stg_customers') }} c
left join {{ ref('stg_orders') }} o on o.customer_id = c.customer_id
group by 1, 2
