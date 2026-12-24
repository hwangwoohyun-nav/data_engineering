{{ config(materialized='table') }}

{#- run 시점에 DB 에서 status 목록을 읽어 열을 만든다 -#}
{%- set statuses = statuses() -%}

select
    customer_id
    {%- for s in statuses %},
    sum(case when status = '{{ s }}' then amount else 0 end) as amount_{{ s }}
    {%- endfor %}
from {{ ref('orders') }}
group by customer_id
