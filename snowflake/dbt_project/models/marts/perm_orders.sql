{{ config(transient=false) }}
select * from {{ ref('stg_orders') }}
