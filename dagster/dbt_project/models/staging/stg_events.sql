select event_id, customer_id, cast(event_at as timestamp) as event_at, kind from {{ source('dagster', 'raw_events') }}
