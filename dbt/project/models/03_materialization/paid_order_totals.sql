{{ config(materialized='table') }}

select customer_id, sum(amount) as total_paid, count(*) as n_orders
from {{ ref('eph_paid_orders') }}
group by customer_id
