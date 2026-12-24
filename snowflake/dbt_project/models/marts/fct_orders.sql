{{ config(cluster_by=['cust']) }}
select cust, sum(amt) as total, count(*) as n from {{ ref('stg_orders') }} group by all
