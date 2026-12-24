{{ config(materialized='incremental', incremental_strategy='merge', unique_key='order_id', file_format=var('merge_format', 'delta')) }}

select id as order_id, customer_id, amount, status, ordered_at
from {{ ref('raw_orders') }}
{% if is_incremental() %}
where ordered_at > (select max(ordered_at) from {{ this }})
{% endif %}
