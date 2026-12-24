# 03. 적재 1: INSERT 와 Stream Load

**한 줄 요약**: 적재 한 번은 **label 이 붙은 트랜잭션 하나** 다. 성공하면 즉시 보이고 실패하면 한 행도 안 들어간다(원자성). 같은 label 을 다시 보내면 거부되므로 재시도가 안전하다(멱등). 다만 Stream Load 는 기본이 **strict_mode=false** 라 못 읽는 값은 NULL 로 바꿔 넣고도 `Success` 라고 답한다.

## 핵심 개념
- **Stream Load**: `PUT http://<feproxy>/api/<db>/<table>/_stream_load` 에 파일 본문을 보낸다(HTTP 헤더가 옵션: `format`, `column_separator`, `columns`, `where`, `strict_mode`, `max_filter_ratio`, `label`). 응답 JSON 의 `Status`(`Success`/`Fail`/`Label Already Exists`/`Publish Timeout`) 와 `NumberTotalRows/LoadedRows/FilteredRows/UnselectedRows`, `TxnId`, `ErrorURL` 을 본다. 주로 소량·실시간 적재(Flink/Kafka 커넥터 내부도 이것).
- **label 멱등**: `label` 헤더를 주면 같은 label 재전송은 `Label Already Exists` + `ExistingJobStatus: FINISHED` 로 거부되고 행은 늘지 않는다. label 을 안 주면 서버가 uuid 를 만든다. `INSERT ... WITH LABEL x` 도 같은 규칙("Label [x] has already been used").
- **오류 행 처리 두 단계**: (1) `strict_mode`: false(기본)면 타입 변환 실패 값을 NULL 로 바꿔 통과, true 면 그 행을 "filtered" 로 센다. (2) `max_filter_ratio`(기본 0): filtered 비율이 이보다 크면 `Fail: too many filtered rows` 로 **전체 롤백**. 빈 칸은 문자열 열엔 `''`, 숫자 열엔 NULL, `\N` 은 NULL.
- **`where` 로 빠진 행은 오류가 아니다**: `NumberUnselectedRows` 로 따로 세고 ratio 에 안 들어간다. `columns: id, name, tmp, v = tmp * 10` 처럼 파일 열 이름을 붙이고 식으로 파생 열을 만든다. JSON 은 `format: json` + `strip_outer_array: true`(배열) 이고 없는 키는 NULL.
- **INSERT 의 strict**: 세션 변수 `enable_insert_strict`(기본 true) 는 "걸러진 행이 있으면 실패". false 로 꺼도 `insert_max_filter_ratio`(기본 0.0) 를 같이 올려야 나쁜 행을 버리고 나머지가 들어간다. `CAST('xx' AS INT)` 는 strict 와 무관하게 NULL 을 돌려준다(SQL 식이지 적재 변환이 아님). 걸러지는 대표 사례는 NOT NULL 키에 NULL.
- **어디서 보나**: `SHOW LOAD` 는 INSERT/Broker Load 만, Stream Load 는 `information_schema.stream_loads`. 둘을 합친 뷰가 `information_schema.loads`(TYPE `INSERT`/`STREAM_LOAD`). 트랜잭션은 `SHOW TRANSACTION FROM db WHERE id = <TxnId>`(`id =` 조건만 허용). 걸러진 행의 이유는 `ErrorURL`(BE 내부 주소, 호스트에서 못 열음) 대신 `SELECT tracking_log FROM information_schema.load_tracking_logs WHERE label = ...` 로.

## 헷갈렸던 점 / 함정
- `strict_mode` 기본값이 false 인 것이 가장 큰 함정: `4,x,abc` 를 INT 열에 보내면 `Success`, `NumberFilteredRows: 0`, 값은 NULL. 데이터 품질을 지키려면 `strict_mode: true` 를 명시한다 (Routine Load 도 같은 기본값).
- `Label Already Exists` 응답도 `information_schema.stream_loads` 에 `CANCELLED`(행 수 -1) 로 남는다. 실패 모니터링에서 이 항목은 "중복 재시도" 지 데이터 문제가 아니다.
- feproxy(nginx) 덕분에 호스트에서 FE 포트 하나로 Stream Load 가 된다. 실제 클러스터에서는 FE 가 BE 로 307 redirect 하므로 클라이언트가 BE 주소에 닿아야 하고 `--location-trusted`(인증 헤더를 redirect 에 그대로) 가 필요하다.

## 오해 → 실제 (테스트로 확인)
- **오해**: INT 열에 `abc` 가 오면 기본 설정에서도 그 행이 걸러져 `Fail` 이다.
  **실제**: `strict_mode` 기본 false 라 NULL 로 들어가고 `Success`. (`test_default_strict_mode_off_turns_bad_values_into_null`)
- **오해**: `SET enable_insert_strict = false` 면 나쁜 행만 버리고 INSERT 가 성공한다.
  **실제**: `insert_max_filter_ratio`(기본 0.0) 때문에 여전히 "Insert has filtered data". 둘 다 바꿔야 한다. (`test_insert_label_and_strictness`)
- **오해**: `SHOW TRANSACTION ... WHERE label = 'x'` 로 찾을 수 있다.
  **실제**: `Where clause should looks like: ID = $transaction_id`. label 로 찾으려면 `information_schema.loads`. (`test_same_label_is_rejected_not_duplicated`)
- **오해**: 거부된 중복 label 전송은 기록에 남지 않는다.
  **실제**: `stream_loads` 에 `CANCELLED`, 오류 메시지 "Label [...] has already been used" 로 남는다. (`test_where_load_records_show_up`)

## 대응 테스트
- [tests/test_03_insert_stream_load.py](../tests/test_03_insert_stream_load.py)

## 참고
- Stream Load 개요: https://docs.starrocks.io/docs/loading/StreamLoad/
- STREAM LOAD 레퍼런스(헤더·응답 필드): https://docs.starrocks.io/docs/sql-reference/sql-statements/loading_unloading/STREAM_LOAD/
- INSERT: https://docs.starrocks.io/docs/sql-reference/sql-statements/loading_unloading/INSERT/
- 적재 중 strict mode: https://docs.starrocks.io/docs/loading/load_concept/strict_mode/
- information_schema.loads: https://docs.starrocks.io/docs/sql-reference/information_schema/loads/
