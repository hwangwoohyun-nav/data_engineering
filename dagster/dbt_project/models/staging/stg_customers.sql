select id as customer_id, name, zip from {{ ref('raw_customers') }}
