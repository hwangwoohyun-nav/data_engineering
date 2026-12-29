# 12. 다중 파일 데이터셋

**한 줄 요약**: `pyarrow.dataset` 은 디렉터리의 parquet 파일들을 하나의 테이블처럼 다룬다. hive 파티션(`year=2020/`) 값은 **파일 안에 없고 디렉터리 이름에만** 있으며, 파티션 필터는 파일을 열지도 않고 거른다. 스키마는 첫 파일 것이 기준이고(열 추가는 `schema=` 로 합쳐야 보인다), `_metadata` 요약 파일로 listing 없이 fragment 와 통계를 얻을 수 있다.

## 핵심 개념
- **쓰기** `ds.write_dataset(table, root, format="parquet", partitioning=["year","region"], partitioning_flavor="hive")` → `year=2020/region=kr/part-0.parquet`. 파일 스키마는 `[v, id]` 뿐이다. 파일 이름은 `basename_template="part-{i}.parquet"`, `max_rows_per_file`/`max_rows_per_group`(후자가 전자보다 크면 `ArrowInvalid`), 파티션 수 상한 `max_partitions=1024`.
- **읽기** `ds.dataset(root, partitioning="hive")` (또는 `pq.read_table(root)`, hive 가 기본) → 스키마 뒤에 `year: int32, region: string` 이 붙는다. 타입은 값에서 추론하므로 고정하려면 `ds.partitioning(pa.schema([...]), flavor="hive")`, 문자열 파티션을 dictionary 로 받으려면 `HivePartitioning.discover(infer_dictionary=True)`. directory flavor(`2020/`) 는 선언이 없으면 열이 그냥 사라진다.
- **파티션 프루닝은 메타데이터만으로**: fragment 마다 `partition_expression`(`(year == 2020) and (region == "kr")`) 이 있고 `get_fragments(filter=)` 가 걸러 준다. `FileSystemHandler` 를 감싸 open 을 세어 보면 `ds.dataset()` 은 스키마 확인용으로 **첫 파일 하나**만 열고, `to_table(filter=year==2021)` 은 그 파티션의 파일 2 개만 연다.
- **`existing_data_behavior`**: 기본 `"error"`(비어 있지 않으면 거부), `"overwrite_or_ignore"`(같은 이름만 덮어쓰고 나머지는 둔다 → 다른 템플릿이면 공존), `"delete_matching"`(이번에 쓰는 파티션 디렉터리를 비우고 쓴다 — 멱등 재적재용).
- **스키마 진화**: 데이터셋 스키마 = **첫 파일**의 스키마 (`ParquetDataset` 도 같다). 뒤 파일에만 있는 열은 버려지고, `schema=pa.unify_schemas([...])` 를 주면 없는 파일에선 null 로 채운다. 타입이 다른 파일은 데이터셋 스키마로 **캐스팅**된다 (`"5"` → 5) — 캐스팅이 불가능한 값에서야 `ArrowInvalid: Failed to parse string`. 즉 "타입 충돌" 은 조용히 지나갈 수 있다.
- `_`/`.` 로 시작하는 파일(`_SUCCESS`, `.crc`, `_metadata`) 은 `ignore_prefixes` 기본값으로 무시된다.
- **`_metadata`**: `write_dataset(file_visitor=lambda f: coll.append(f.metadata))` 로 모은 각 파일의 `FileMetaData`(row group 의 `file_path` 가 상대 경로로 채워져 있다) 를 `pq.write_metadata(파일 스키마, root/"_metadata", metadata_collector=coll)` 로 합친다 (파티션 열이 없는 **파일** 스키마여야 `AppendRowGroups requires equal schemas` 가 안 난다). 결과는 3 파일 × row group 의 footer 를 합친 1.6 KB 짜리 parquet(데이터 없음). `ds.parquet_dataset("_metadata", partitioning="hive")` 는 디렉터리 listing 없이 fragment 와 row group 통계를 전부 준다 (객체 저장소에서 listing 과 footer 읽기를 모두 아낀다). 옛 `pq.write_to_dataset(metadata_collector=)` 는 uuid 파일 이름을 쓴다.
- 파일 하나 = fragment, `fragment.split_by_row_group()` 으로 row group fragment (08장).

## 헷갈렸던 점 / 함정
- `PyFileSystem` 같은 비로컬 파일시스템에는 `Path` 객체를 못 넘긴다 (`Expected string path`).
- `file_visitor` 호출 순서는 비결정적이다 (파티션 병렬 쓰기). 정렬해서 비교한다.
- `_metadata` 는 Spark 가 쓰지 않는 pyarrow/parquet-mr 관례다. 파일이 바뀌면 직접 다시 만들어야 하고(일관성 보장 없음), 그래서 Iceberg/Delta 가 자체 메타데이터를 둔다 (14장).

## 오해 → 실제
- **오해**: 파일마다 `id` 타입이 int64/string 으로 다르면 읽을 때 바로 실패할 것이다.
  **실제**: 첫 파일 스키마(int64) 로 캐스팅해 `"5"` 는 5 가 되고, `"x"` 가 나와서야 실패한다. `test_schema_evolution_across_files`.

## 대응 테스트
- [tests/test_12_datasets.py](../tests/test_12_datasets.py)

## 참고
- Tabular Datasets: https://arrow.apache.org/docs/python/dataset.html
- `write_dataset`: https://arrow.apache.org/docs/python/generated/pyarrow.dataset.write_dataset.html
- `_metadata`/`write_metadata`: https://arrow.apache.org/docs/python/parquet.html#writing-metadata-and-common-metadata-files
