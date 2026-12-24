# 11. Routine Load: Kafka 를 상주 잡으로 소비

**한 줄 요약**: `CREATE ROUTINE LOAD` 하나로 FE 가 Kafka 토픽을 **끊임없이** 읽어 테이블에 넣는 상주 잡을 만든다. 잡은 파티션별 오프셋을 스스로 관리하고 배치마다 트랜잭션 하나로 커밋한다(exactly-once). 오류 행이 `max_error_number`(기본 0) 를 넘으면 **PAUSED** 로 멈추고, 고친 뒤 `ALTER` + `RESUME` 으로 이어간다. JSON 파싱 자체가 안 되는 메시지는 기본 설정에선 잡을 멈추지 않고 태스크만 무한 실패하므로 `pause_on_fatal_parse_error=true` 를 켜는 편이 낫다.

## 핵심 개념
- **생성**: `CREATE ROUTINE LOAD <job> ON <table> COLUMNS TERMINATED BY ",", COLUMNS (...) PROPERTIES (...) FROM KAFKA ("kafka_broker_list"=..., "kafka_topic"=..., "property.kafka_default_offsets"="OFFSET_BEGINNING")`. 브로커 주소는 **BE 가 보는 주소** 다(여기선 docker 네트워크의 `kafka:9092`). 오프셋 기본값은 `OFFSET_END` 라 잡 생성 이후 메시지만 읽는다. 파티션은 자동 발견(`currentKafkaPartitions`), consumer group 은 `<job>_<uuid>` 로 자동 생성.
- **관찰**: `SHOW ROUTINE LOAD FOR <job>` 의 `State`(NEED_SCHEDULE/RUNNING/PAUSED/STOPPED/CANCELLED/UNSTABLE), `Statistic`(JSON: loadedRows/errorRows/totalRows/committedTaskNum/abortedTaskNum), `Progress`(파티션별 **마지막으로 소비한 오프셋**, 0부터), `LatestSourcePosition`(토픽 끝), `ReasonOfStateChanged`, `TrackingSQL`(`information_schema.load_tracking_logs`), `OtherMsg`(실패한 태스크 메시지).
- **병렬도**: `desired_concurrent_number` 는 희망값이고 실제는 `min(살아있는 BE 수, 파티션 수, desired, max_routine_load_task_concurrent_num)`. allin1 은 BE 1 이라 2 를 줘도 `CurrentTaskNum=1`.
- **오류 행**: 열 수가 안 맞는 CSV 한 줄 → `errorRows=1`, 기본 `max_error_number=0` 을 넘어 **PAUSED** (`ErrorReason{errCode = 102, msg='Current error rows: 1 is more than max error num: 0 ...'}`). 단 **같은 배치의 정상 행은 적재된다** (loadedRows 9 / totalRows 10). `ErrorLogUrls` 는 BE 내부 8040 포트라 호스트에선 `TrackingSQL` 을 실행해 본다 (오류 행 원문이 나온다).
- **PAUSE / ALTER / RESUME / STOP**: PAUSED 동안은 새 메시지를 안 먹는다. `ALTER ROUTINE LOAD ... PROPERTIES` 는 PAUSED 상태에서만 가능(`max_error_number`, `desired_concurrent_number` 등). RESUME 하면 **오류 행 다음 오프셋부터** 이어간다(재처리 없음, 오류 행은 버려짐). 이미 PAUSED 인 잡을 다시 PAUSE 하면 `Could not transform PAUSED to PAUSED`. `STOP` 은 되돌릴 수 없고 `SHOW ROUTINE LOAD FOR` 에서 사라진다(`SHOW ALL ROUTINE LOAD` 로만 보임, `RESUME` 불가).
- **JSON**: `"format"="json"`, `"jsonpaths"="[\"$.id\", \"$.loc.city\", ...]"` 로 중첩 경로를 열에 매핑(여분 키는 무시). 메시지 하나가 JSON 배열이면 `"strip_outer_array"="true"` 로 배열 원소마다 한 행. 이때 **객체 하나짜리 메시지** 는 치명적 파싱 오류다: `pause_on_fatal_parse_error=true` 면 PAUSED(errCode 5611 "the value should be array type with strip_outer_array=true"), 기본값(false) 이면 태스크가 "previous task aborted because of parse error" 로 **계속 실패하면서 잡은 RUNNING** 이고 `ReasonOfStateChanged` 는 비어 있다. 모니터링 지표가 없으면 멈춘 줄도 모른다.

## 헷갈렸던 점 / 함정
- 브로커 주소를 호스트 기준(`127.0.0.1:19092`) 으로 주면 BE 컨테이너가 못 붙는다. BE 가 닿는 주소를 준다.
- `Progress` 는 "다음에 읽을 오프셋" 이 아니라 "마지막으로 읽은 오프셋" 이다. 파티션 2 개에 7 건을 넣으면 합이 5.
- 테스트는 토픽을 uuid 로 만들고 끝나면 지우며, 잡도 `STOP` 하고 DB 를 `DROP ... FORCE` 한다 (잡이 남아 있으면 FE 가 계속 Kafka 에 붙는다).

## 오해 → 실제 (테스트로 확인)
- **오해**: `strip_outer_array=true` 잡에 객체 메시지를 보내면 오류 행으로 세어져(`errorRows`) `max_error_number` 규칙으로 PAUSED 된다.
  **실제**: 파싱 자체가 실패해 태스크가 abort 되고(`abortedTaskNum` 증가) 잡은 RUNNING 인 채 같은 오프셋을 영원히 재시도한다. `pause_on_fatal_parse_error=true` 를 줘야 PAUSED 가 된다. (`test_fatal_parse_error_without_pause_property_aborts_tasks_forever`)
- **오해**: `desired_concurrent_number=2` 로 ALTER 하면 태스크가 2 개가 된다.
  **실제**: BE 가 1 대라 `CurrentTaskNum=1`. (`test_pause_resume_alter_stop`)
- **오해**: loadedRows 가 올라간 직후 SELECT 하면 행이 보인다.
  **실제**: 커밋과 publish 사이에 잠깐 비는 순간이 있어 `count(*)` 를 `wait_for` 로 기다려야 했다. (`test_json_format_with_jsonpaths`)

## 대응 테스트
- [tests/test_11_routine_load.py](../tests/test_11_routine_load.py) (kafka 주제의 브로커 `127.0.0.1:19092` 가 없으면 skip, 약 80초)

## 참고
- CREATE ROUTINE LOAD: https://docs.starrocks.io/docs/sql-reference/sql-statements/loading_unloading/routine_load/CREATE_ROUTINE_LOAD/
- SHOW ROUTINE LOAD: https://docs.starrocks.io/docs/sql-reference/sql-statements/loading_unloading/routine_load/SHOW_ROUTINE_LOAD/
- Routine Load 안내: https://docs.starrocks.io/docs/loading/RoutineLoad/
