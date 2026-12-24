select sum(amount) as revenue from {{ ref('fin_private') }}
