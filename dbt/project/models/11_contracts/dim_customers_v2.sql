select customer_id, name, lower(country) as country_code
from {{ ref('customers') }}
