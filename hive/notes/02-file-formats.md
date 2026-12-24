# 02. 파일 포맷과 SerDe

**한 줄 요약**: 테이블의 "포맷" 은 메타스토어에 적힌 InputFormat/OutputFormat/SerDe 세 클래스 이름이다. 파일은 그 클래스가 읽고 쓰는 바이트일 뿐이라 pyarrow 로 ORC/Parquet 을 Hive 없이 읽을 수 있고, 반대로 메타데이터만 바꾸면(`ALTER ... SET FILEFORMAT`) 파일과 어긋나 읽기가 깨진다.

## 핵심 개념
- **TEXTFILE (기본)**: `TextInputFormat` + `LazySimpleSerDe`. 구분자를 안 주면 필드 구분자는 `\x01`(Ctrl-A), NULL 은 `\N`, 행은 `\n`. `ROW FORMAT DELIMITED FIELDS TERMINATED BY ','` 로 바꿀 수 있지만 **quote 가 없다**: 값 안의 콤마가 그대로 써져서 다시 읽으면 열이 밀린다 (`'c,d'` → `'c'`). `NULL DEFINED AS ''` 로 NULL 표기를 바꿀 수 있다.
- **ORC**: `OrcInputFormat`/`OrcSerde`. 기본 압축 ZLIB (`orc.compress`). pyarrow `orc.ORCFile` 로 스키마·압축·행을 읽을 수 있다. Hive 의 네이티브 포맷이라 ACID(06장)·벡터화 실행의 전제.
- **PARQUET**: `MapredParquetInputFormat`. Hive 가 쓴 파일의 `created_by` 는 `parquet-mr`, **기본 압축은 UNCOMPRESSED** (`parquet.compression` 을 테이블 속성이나 세션에 줘야 한다). Spark/Trino 와 주고받을 때 가장 흔한 포맷.
- **크기**: 같은 반복적인 2만 행에서 ORC < Parquet < TEXT (ORC 는 텍스트의 1/10 이하). 데이터 파일 이름은 포맷과 무관하게 `000000_0` 이다.
- **SerDe = 직렬화 규칙**. 같은 TEXTFILE 이라도 SerDe 를 바꾸면 읽고 쓰는 법이 달라진다:
  - `OpenCSVSerde`: quote/escape 처리. 모든 값을 `"` 로 감싸 쓰고, NULL 은 빈 칸. **쿼리 결과의 모든 열은 STRING** (`typeof(id)` 가 `string`, 빈 칸은 NULL 이 아니라 `''`). `DESCRIBE` 는 선언한 타입(`int`)을 보여 주므로 속기 쉽다. `id + 1` 은 double 로 계산된다.
  - `JsonSerDe` (`STORED AS JSONFILE`, Hive 4 내장 `org.apache.hadoop.hive.serde2.JsonSerDe`): 한 줄에 JSON 객체 하나. ARRAY/MAP 이 JSON 배열/객체로 써진다. 손으로 쓴 파일을 `LOAD DATA` 하면 모르는 키는 무시, 없는 키는 NULL.
- **압축 출력**: `SET hive.exec.compress.output=true` 면 텍스트 파일이 `000000_0.deflate` 로 써진다 (기본 codec `DefaultCodec`). 읽을 때는 확장자로 codec 을 알아낸다. ORC/Parquet 은 자체 압축이라 이 설정과 무관.
- **`ALTER TABLE ... SET FILEFORMAT`** 은 메타데이터만 바꾼다. TEXT → ORC 로 바꾸면 기존 텍스트 파일을 ORC 로 읽으려다 실패하고, 새 INSERT 는 ORC 로 써져 디렉터리에 두 포맷이 섞인다. ORC 에서 다른 포맷으로 되돌리는 것은 `Changing file format (from ORC) is not supported` 로 막혀 있다. 포맷을 바꾸려면 CTAS 로 새 테이블을 만든다.

## 헷갈렸던 점 / 함정
- Hive 에는 `sequence()` 가 없다 (Spark 함수). 숫자 열을 만들려면 `posexplode(split(space(n-1), ' '))` 같은 트릭을 쓴다.
- `DESCRIBE` 의 타입과 쿼리 결과의 타입이 다를 수 있다 (OpenCSVSerde). 결과 타입은 `cursor.description` 이나 `typeof()` 로 본다.
- `impyla` 로 세션 설정(`SET hive.exec.compress.output=true`)을 쓸 때는 같은 cursor 로 INSERT 까지 보내야 한다 (01장).

## 오해 → 실제
- **오해**: Hive 가 쓰는 Parquet 은 SNAPPY 로 압축된다.
  **실제**: UNCOMPRESSED. ORC 는 ZLIB. `test_parquet_file_is_readable_by_pyarrow`.
- **오해**: OpenCSVSerde 테이블은 `DESCRIBE` 부터 모든 열이 string 으로 보인다.
  **실제**: `DESCRIBE` 는 선언한 `int`/`double` 을 보여 주고, 결과 열만 STRING 이다. `test_open_csv_serde_turns_every_column_into_string`.
- **오해**: `SET FILEFORMAT` 은 어느 방향이든 메타데이터만 바뀌므로 되돌릴 수 있다.
  **실제**: ORC 에서 다른 포맷으로는 거부된다. `test_alter_fileformat_changes_metadata_only`.
- (맞은 예측) 기본 구분자 `\x01`·NULL `\N`, ORC ZLIB, 압축 출력 `.deflate`, TEXT→ORC 변경 뒤 읽기 실패.

## 대응 테스트
- [tests/test_02_file_formats.py](../tests/test_02_file_formats.py)

## 참고
- 파일 포맷: https://cwiki.apache.org/confluence/display/Hive/FileFormats , ORC: https://cwiki.apache.org/confluence/display/Hive/LanguageManual+ORC , Parquet: https://cwiki.apache.org/confluence/display/Hive/Parquet
- SerDe: https://cwiki.apache.org/confluence/display/Hive/SerDe , CSV SerDe: https://cwiki.apache.org/confluence/display/Hive/CSV+Serde , JSON SerDe: https://cwiki.apache.org/confluence/display/Hive/LanguageManual+DDL#LanguageManualDDL-JSON
- 압축 저장: https://cwiki.apache.org/confluence/display/Hive/CompressedStorage
