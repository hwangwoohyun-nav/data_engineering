select n.nationkey, n.name as nation, r.name as region
from {{ source('tpch', 'nation') }} n
join {{ source('tpch', 'region') }} r on n.regionkey = r.regionkey
