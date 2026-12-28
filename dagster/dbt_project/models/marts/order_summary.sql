{{ config(tags=['daily'], meta={'dagster': {'owners': ['team:data']}}) }}
select status, count(*) as orders, sum(amount) as amount from {{ ref('stg_orders') }} group by 1
