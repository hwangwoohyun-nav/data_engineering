{% if var('break_fct') %}
select customer, sum(amount) as total, this_column_does_not_exist from {{ ref('stg_orders') }} group by customer
{% else %}
select customer, sum(amount) as total, count(*) as n from {{ ref('stg_orders') }} where status = 'paid' group by customer
{% endif %}
