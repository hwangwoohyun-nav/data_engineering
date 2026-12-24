{{ config(materialized='table') }}

select id as order_id, customer_id, amount, status, ordered_at
from {{ ref('raw_orders') }}
