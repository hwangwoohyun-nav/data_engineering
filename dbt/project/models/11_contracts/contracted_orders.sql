{{ config(materialized='table') }}

select
    {% if var('null_order_id', false) %} cast(null as integer) {% else %} order_id {% endif %} as order_id,
    customer_id,
    {% if var('break_contract', false) %} cast(amount as varchar) {% else %} amount {% endif %} as amount,
    status
from {{ ref('orders') }}
