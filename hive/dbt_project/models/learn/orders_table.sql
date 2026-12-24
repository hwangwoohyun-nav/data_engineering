{{ config(materialized='table', file_format='orc') }}
SELECT id, name, amt FROM {{ ref('raw_orders') }}
