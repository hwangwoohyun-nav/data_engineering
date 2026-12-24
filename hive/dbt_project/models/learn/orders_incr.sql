{{ config(materialized='incremental', incremental_strategy='append', file_format='orc') }}
SELECT id, name, amt FROM {{ ref('orders_table') }}
{% if is_incremental() %}
WHERE id > (SELECT max(id) FROM {{ this }})
{% endif %}
