{{ config(materialized='table') }}

select o.customer_id, c.country, sum(o.amount) as total_amount, count(*) as n_orders
from {{ ref('orders') }} o
join {{ ref('customers') }} c using (customer_id)
group by 1, 2
