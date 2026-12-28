select order_id, customer, amount, status from {{ ref('orders') }}
