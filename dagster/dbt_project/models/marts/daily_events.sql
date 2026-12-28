{{ config(materialized='incremental', unique_key='event_id', tags=['incremental']) }}
select event_id, customer_id, event_at, kind from {{ ref('stg_events') }}
{% if is_incremental() %}
where event_at >= '{{ var("start_date") }}' and event_at < '{{ var("end_date") }}'
{% endif %}
