{% docs order_status %}
주문 상태. 하나의 값만 가진다:

- `paid`: 결제 완료
- `refunded`: 환불됨
- `pending`: 결제 대기
{% enddocs %}

{% docs documented_orders %}
04장 `orders` 를 그대로 노출하되 **문서화** 설정(persist_docs, doc 블록)을 붙인 모델.
{% enddocs %}
