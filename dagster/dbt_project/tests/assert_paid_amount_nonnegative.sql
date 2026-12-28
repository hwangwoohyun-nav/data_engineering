-- singular test: ref 가 하나면 dagster-dbt 가 그 모델의 asset check 로 올린다
select * from {{ ref('customers') }} where paid_amount < 0
