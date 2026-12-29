-- 적재 대상 샘플 DB: shop (스키마 sales / inventory, 테이블 주석, FK, 뷰)
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;

CREATE SCHEMA inventory;
CREATE SCHEMA sales;
CREATE SCHEMA scratch;

CREATE TABLE inventory.products (
    product_id   serial PRIMARY KEY,
    sku          text NOT NULL UNIQUE,
    name         text NOT NULL,
    category     text NOT NULL,
    unit_price   numeric(10, 2) NOT NULL CHECK (unit_price >= 0),
    created_at   timestamptz NOT NULL DEFAULT now()
);
COMMENT ON TABLE inventory.products IS '판매 상품 마스터';
COMMENT ON COLUMN inventory.products.sku IS '재고 관리 단위 코드 (유일)';
COMMENT ON COLUMN inventory.products.unit_price IS '정가 (KRW)';

CREATE TABLE inventory.stock (
    product_id  int PRIMARY KEY REFERENCES inventory.products (product_id),
    quantity    int NOT NULL DEFAULT 0,
    updated_at  timestamptz NOT NULL DEFAULT now()
);
COMMENT ON TABLE inventory.stock IS '상품별 현재 재고 수량';

CREATE TABLE sales.customers (
    customer_id  serial PRIMARY KEY,
    email        text NOT NULL UNIQUE,
    full_name    text NOT NULL,
    phone        text,
    country      char(2) NOT NULL DEFAULT 'KR',
    signed_up_at timestamptz NOT NULL DEFAULT now()
);
COMMENT ON TABLE sales.customers IS '고객 (개인정보 포함)';
COMMENT ON COLUMN sales.customers.email IS '로그인 이메일';

CREATE TABLE sales.orders (
    order_id     serial PRIMARY KEY,
    customer_id  int NOT NULL REFERENCES sales.customers (customer_id),
    status       text NOT NULL CHECK (status IN ('pending', 'paid', 'shipped', 'cancelled')),
    ordered_at   timestamptz NOT NULL DEFAULT now()
);
COMMENT ON TABLE sales.orders IS '주문 헤더';

CREATE TABLE sales.order_items (
    order_id    int NOT NULL REFERENCES sales.orders (order_id),
    line_no     int NOT NULL,
    product_id  int NOT NULL REFERENCES inventory.products (product_id),
    quantity    int NOT NULL CHECK (quantity > 0),
    unit_price  numeric(10, 2) NOT NULL,
    PRIMARY KEY (order_id, line_no)
);
COMMENT ON TABLE sales.order_items IS '주문 상세 (주문 시점 단가 스냅샷)';

CREATE VIEW sales.v_order_totals AS
SELECT o.order_id,
       o.customer_id,
       c.country,
       o.status,
       o.ordered_at,
       sum(i.quantity * i.unit_price) AS total_amount,
       count(*)                       AS item_count
FROM sales.orders o
JOIN sales.customers c ON c.customer_id = o.customer_id
JOIN sales.order_items i ON i.order_id = o.order_id
GROUP BY o.order_id, o.customer_id, c.country, o.status, o.ordered_at;
COMMENT ON VIEW sales.v_order_totals IS '주문별 합계 금액';

INSERT INTO inventory.products (sku, name, category, unit_price)
SELECT 'SKU-' || lpad(g::text, 4, '0'),
       'Product ' || g,
       (ARRAY['book', 'toy', 'food', 'tool'])[1 + g % 4],
       (1000 + (g * 137) % 50000)::numeric(10, 2)
FROM generate_series(1, 40) g;

INSERT INTO inventory.stock (product_id, quantity)
SELECT product_id, (product_id * 7) % 100 FROM inventory.products;

INSERT INTO sales.customers (email, full_name, phone, country)
SELECT 'user' || g || '@example.com',
       'User ' || g,
       CASE WHEN g % 5 = 0 THEN NULL ELSE '010-0000-' || lpad(g::text, 4, '0') END,
       (ARRAY['KR', 'JP', 'US'])[1 + g % 3]
FROM generate_series(1, 30) g;

INSERT INTO sales.orders (customer_id, status, ordered_at)
SELECT 1 + g % 30,
       (ARRAY['pending', 'paid', 'shipped', 'cancelled'])[1 + g % 4],
       now() - (g || ' hours')::interval
FROM generate_series(1, 120) g;

INSERT INTO sales.order_items (order_id, line_no, product_id, quantity, unit_price)
SELECT o.order_id,
       ln,
       1 + (o.order_id * ln) % 40,
       1 + (o.order_id + ln) % 5,
       p.unit_price
FROM sales.orders o
CROSS JOIN generate_series(1, 1 + o.order_id % 3) ln
JOIN inventory.products p ON p.product_id = 1 + (o.order_id * ln) % 40;

-- 필터 패턴 실습용: 적재에서 제외할 스키마/테이블
CREATE TABLE scratch.tmp_notes (id int, note text);
CREATE TABLE sales.tmp_backup_orders AS SELECT * FROM sales.orders;
