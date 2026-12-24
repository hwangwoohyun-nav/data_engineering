{{ config(materialized='incremental', incremental_strategy='append') }}

select *
from {{ source('raw', 'events') }}
{% if is_incremental() %}
where loaded_at > (select coalesce(max(loaded_at), '1900-01-01'::timestamp) from {{ this }})
{% endif %}
