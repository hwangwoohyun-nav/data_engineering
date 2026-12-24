select id, cust, amt, updated_at from {{ source('raw', 'orders') }}
