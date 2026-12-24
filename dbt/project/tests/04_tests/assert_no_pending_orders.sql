{{ config(severity=var('pending_severity', 'warn')) }}

-- singular test: 실패 행을 돌려주는 SELECT. 심각도는 var 로 바꿔 build 의 전파를 실험한다.
select order_id, status
from {{ ref('orders') }}
where status = 'pending'
