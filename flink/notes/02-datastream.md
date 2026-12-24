# 02. DataStream 기본 연산: 타입 정보, map/flat_map/filter, key_by, union/connect, side output

**한 줄 요약**: PyFlink DataStream 의 Python 함수는 Flink 가 내용을 모르는 블랙박스다. 그래서 `output_type` 으로 타입을 알려줘야 Java 쪽(키 분배, 싱크, Table 변환)이 데이터를 해석할 수 있고, 알려주지 않으면 pickle 바이트로만 흐른다.

## 핵심 개념
- **TypeInformation**: `from_collection(data, type_info=...)`, `map(f, output_type=...)` 로 지정. 없으면 `PickledByteArrayTypeInfo` — Python 객체(list, dict 무엇이든)를 pickle 로 직렬화해 그대로 흘린다. Python 연산자끼리는 이걸로 충분하고 `key_by().reduce()` 도 된다. 타입이 필요한 때는 Java 연산자/싱크/Table API 로 넘길 때 (03장, 09장).
- **Types**: `Types.INT()/STRING()/TUPLE([...])/ROW([...])/ROW_NAMED([names],[types])/LIST()/MAP()/PICKLED_BYTE_ARRAY()`. 선언한 타입이 **Python 객체의 모양을 결정** 한다: `ROW` 로 선언하면 tuple 을 넣어도 `Row` 로 나오고, `TUPLE` 로 선언하면 `Row` 를 넣어도 tuple 로 나온다. `ROW_NAMED` 는 `r.id`, `r["id"]` 둘 다 되고 `ROW` 는 `f0, f1, …`.
- **타입 불일치는 실행 때 터진다**: `output_type=Types.INT()` 인데 문자열을 돌려주면 그래프 생성은 통과하고, Python worker 에서 `TypeError: an integer is required` → `Job execution failed`.
- **map / flat_map / filter**: lambda, 함수, `MapFunction`/`FlatMapFunction` 클래스 모두 가능. `flat_map` 은 list 를 반환하거나 generator 로 yield. 클래스로 쓰면 `open(ctx)` 에서 `RuntimeContext`(subtask index, state 등) 를 얻는다. `filter` 는 truthy 값이면 된다.
- **key_by**: `key_by(selector, key_type=None)`. 같은 키는 항상 같은 subtask 로 가고(HASH), 키 안에서는 입력 순서가 유지된다. 복합 키는 tuple 을 돌려주고 `key_type=Types.TUPLE([...])`. `KeyedStream.process()` 에는 `KeyedProcessFunction` 만 받으며 `ctx.get_current_key()` 로 키를 안다.
- **union vs connect**: `union` 은 같은 타입만 (`Cannot union streams of different types`). 타입이 다르면 `connect` 후 `CoMapFunction(map1, map2)` / `CoFlatMapFunction` 으로 각각 처리해 하나의 출력 타입으로 합친다.
- **side output**: `OutputTag("name", type)` 를 만들고 `ProcessFunction` 에서 `yield tag, value`. 메인 스트림은 `process()` 결과, 곁가지는 `ds.get_side_output(tag)`. 한 번 지나가면서 여러 갈래로 나누는 공식 방법 (filter 두 번보다 싸다).

## 헷갈렸던 점 / 함정
- `Row` 는 `<` 비교가 안 된다. 테스트에서 정렬하려면 `sorted(rows, key=lambda r: r[0])`.
- `KeyedStream.process(ProcessFunction())` 은 `TypeError: KeyedProcessFunction is required for KeyedStream`. 키가 있는 스트림은 Keyed 버전 클래스를 쓴다 (`KeyedProcessFunction`, `KeyedCoProcessFunction`).
- Python 함수의 예외는 Java 스택(`Failed to fetch next result → Job execution failed → Error received from SDK harness`) 깊숙이 묻혀 나온다. 원인은 `TypeError:` 같은 Python 줄을 찾는다.
- 기본 restart strategy 가 없어서(`NoRestartBackoffTimeStrategy`) 로컬에서는 한 번 실패하면 바로 잡이 죽는다. 07장에서 다룬다.
- `partition_custom` 은 이 버전에서 바로 `process()` 로 이으면 `The partition number should be a positive value, got -1` 이 나서 다루지 않았다.

## 오해 → 실제
- **오해**: `output_type` 없이 `map` 하면 `key_by` 같은 키 연산이 안 된다.
  **실제**: pickle 타입(`PickledByteArrayTypeInfo`)으로 흐르고 `key_by().reduce()` 도 된다. 타입은 Java 쪽으로 넘길 때 필요하다. (`test_without_output_type_everything_is_pickled_but_still_works`)
- **오해**: `Types.ROW` 로 선언하고 tuple 을 넣으면 그대로 tuple 이 나온다.
  **실제**: 선언한 타입이 결정한다. ROW 면 `Row(f0=…, f1=…)`, TUPLE 이면 tuple. (`test_declared_type_decides_python_object_shape`)
- **오해**: `output_type` 이 틀리면 그래프를 만들 때 바로 에러가 난다.
  **실제**: `execute` 해서 worker 가 직렬화할 때 `TypeError` 로 잡 전체가 실패한다. (`test_wrong_output_type_fails_at_runtime_not_at_graph_build`)
- **오해**: side output 은 `ProcessFunction` 에서 `yield tag, v` 만 하면 되고, `get_side_output` 은 결과를 꺼낼 때 부르면 된다.
  **실제**: 실행 **전에** `get_side_output(tag)` 를 불러 연산자에 태그를 등록해야 한다. 안 하면 `(tag, v)` 튜플이 일반 출력으로 취급돼 타입 에러로 잡이 죽는다. (`test_side_output_must_be_registered_before_execution`)

## 스스로 답해볼 질문
1. `key_by` 뒤 `map` 에서 "같은 키는 같은 subtask" 가 보장되는데, 이 보장이 상태(06장)와 어떻게 연결되나?
2. `union` 대신 `connect` 를 써야 하는 경우와, `connect` 가 `union` 보다 할 수 있는 일이 하나 더 있다면 (힌트: 한쪽 스트림을 설정으로 쓰기, 06장 broadcast state).
3. filter 두 번 vs side output 한 번: 데이터가 한 번 더 읽히는 것 말고 어떤 차이가 더 있나?

## 대응 테스트
- [tests/test_02_datastream.py](../tests/test_02_datastream.py)

## 참고
- DataStream 연산자: https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/datastream/operators/overview/
- PyFlink 데이터 타입 (Types): https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/python/datastream/data_types/
- PyFlink 연산자 가이드: https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/python/datastream/operators/overview/
- Side outputs: https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/datastream/side_output/
- ProcessFunction: https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/datastream/operators/process_function/
