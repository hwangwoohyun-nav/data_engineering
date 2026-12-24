{{ config(properties={"format": "'PARQUET'", "partitioning": "ARRAY['region']"}) }}
select nationkey, nation, region, {{ dbt.current_timestamp() }} as built_at
from {{ ref('stg_nation') }}
