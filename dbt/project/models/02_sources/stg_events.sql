select event_id, user_id, event_type, loaded_at
from {{ source('raw', 'events') }}
