{{ config(
    materialized='incremental',
    incremental_strategy='microbatch',
    event_time='loaded_at',
    begin='2024-01-01',
    batch_size='year',
) }}

select event_id, user_id, event_type, loaded_at
from {{ source('raw', 'events') }}
