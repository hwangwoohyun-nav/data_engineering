{{ config(materialized='table', tags=statuses()) }}

select
    order_id,
    {{ to_cents('amount') }} as amount_cents,
    '{{ execute }}' as execute_flag,
    '{{ var("since") }}' as since,
    '{{ env_var("LEARN_DBT_REGION", "kr") }}' as region,
    {{ now_text() }} as compiled_at,
    {{ dbt_utils.generate_surrogate_key(['customer_id', 'ordered_at']) }} as order_sk
from {{ ref('orders') }}
where ordered_at >= '{{ var("since") }}'
