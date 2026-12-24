{{ config(materialized='incremental', unique_key='event_id', incremental_strategy='merge') }}

select event_id, user_id, event_type, loaded_at
from {{ source('raw', 'events') }}
{% if is_incremental() %}
where loaded_at > (select coalesce(max(loaded_at), '1900-01-01'::timestamp) from {{ this }})
{% endif %}
