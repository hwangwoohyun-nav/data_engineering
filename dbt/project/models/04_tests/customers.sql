{{ config(materialized='table') }}

select id as customer_id, name, country, postal_code, signup_date
from {{ ref('raw_customers') }}
