{{ config(materialized='view') }}
SELECT id, amt * 2 AS amt2 FROM {{ ref('orders_table') }}
