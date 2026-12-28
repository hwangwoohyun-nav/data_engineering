# 09. 이벤트 알림 (bucket notification)

**한 줄 요약**: 객체에 일어난 일(생성/삭제/접근…) 을 **타깃**(webhook, Kafka, AMQP, NATS, PostgreSQL, Redis, Elasticsearch…) 으로 밀어 준다. 타깃은 서버 전역 설정(`notify_<종류>:<이름>`, 설정 시 연결을 확인하고 **재시작해야 ARN 이 생긴다**), 구독은 버킷별(`mc event add` = S3 `PutBucketNotificationConfiguration`, prefix/suffix 필터). payload 는 S3 이벤트 JSON(`Records[0]`) 에 MinIO 가 `Key`/`EventName` 을 덧붙인 형태이고 객체 키는 URL 인코딩이다. `queue_dir` 를 주면 타깃이 죽어 있는 동안 이벤트를 디스크에 쌓았다가 다시 보낸다. 타깃 없이 바로 받으려면 `ListenBucketNotification`(`mc watch`).

## 핵심 개념
- **타깃 등록** (`test_webhook_target_and_prefix_suffix_filter`): `mc admin config set local notify_webhook:learn endpoint=http://… auth_token=… queue_dir=/tmp/events queue_limit=1000`. 설정 시점에 실제로 접속해 보고(안 되면 `connection refused` 로 거부, Kafka 도 `out of available brokers`), `mc admin service restart` 뒤에야 `mc admin info` 의 `sqsARN` 에 `arn:minio:sqs::learn:webhook` 이 나타나고 `config get notify_webhook:learn` 으로 보인다(재시작 전엔 "no target"). `auth_token` 같은 민감 키는 `config get` 에 안 나온다. ARN 형식은 `arn:minio:sqs:<region>:<이름>:<종류>`.
- **버킷 구독**: `mc event add local/<bucket> <ARN> --event put,get,delete --prefix in/ --suffix .csv`. mc 의 `put` 은 `s3:ObjectCreated:*`, `delete` 는 `s3:ObjectRemoved:*`, `get` 은 `s3:ObjectAccessed:*` 로 펼쳐지고, boto3 `put_bucket_notification_configuration(QueueConfigurations=[{Id, QueueArn, Events, Filter}])` 과 같은 저장소를 쓴다(`get_bucket_notification_configuration` 으로 서로 보인다). 없는 ARN 은 "destination ARN does not exist". `mc event rm <bucket> --force` 는 전부 삭제.
- **payload**: `{"EventName", "Key": "<bucket>/<디코딩된 키>", "Records": [{eventVersion 2.0, eventSource "minio:s3", eventTime, eventName, userIdentity.principalId, requestParameters(sourceIPAddress), responseElements(x-amz-request-id, x-minio-deployment-id, x-minio-origin-endpoint), s3{bucket{name, arn}, object{key(URL 인코딩: `in%2Fa+b.csv`), size, eTag, contentType, userMetadata, versionId, sequencer}}, source{host, userAgent}}]}`. webhook 은 `POST`, `Content-Type: application/json`, `Authorization: Bearer <auth_token>`. **POST 하나에 Record 하나**다.
- **이벤트 이름** (`test_event_types_via_s3_api_configuration`): `ObjectCreated:Put|Copy|CompleteMultipartUpload|Post`, `ObjectAccessed:Get|Head`(presigned 포함), `ObjectRemoved:Delete`(배치 삭제는 키마다 한 건), 버저닝 버킷의 삭제는 `ObjectRemoved:DeleteMarkerCreated`. `UploadPart` 자체는 이벤트가 없다. 그 밖에 `ObjectTransition`, `ObjectRestore`, `Replication`, `ILM` 류가 있다(`mc event add --event` 의 이름 목록).
- **queue_dir / queue_limit** (`test_queue_dir_keeps_events_while_target_is_down`): 타깃이 안 받으면 `queue_dir/minio-webhook-<이름>/<uuid>.event` 로 저장하고, 살아나면 순서대로 재전송한 뒤 파일을 지운다(몇 초 안). `queue_limit`(기본 100000) 을 넘으면 버린다. 디렉터리는 컨테이너 안이므로 운영에선 영속 볼륨에 둔다. queue_dir 가 없으면 메모리 큐라 재시작하면 사라진다.
- **ListenBucketNotification** (`test_listen_bucket_notification_needs_no_target`): S3 에 없는 MinIO 확장. 클라이언트가 HTTP 연결을 열어 두고 이벤트를 스트림으로 받는다(`minio-py listen_bucket_notification`, `mc watch`). 타깃 설정이 필요 없지만 **연결 이후** 것만 오고 끊기면 유실된다 — 디버깅/개발용. 스트림의 키는 인코딩되지 않는다.
- **Kafka 타깃** (`test_kafka_target`): `notify_kafka:learn brokers=kafka:9092 topic=learn-minio-events`(+ `sasl_*`, `tls_*`, `queue_dir`). 메시지 **키 = `<bucket>/<object>`**(같은 객체는 같은 파티션), 값 = webhook 과 같은 JSON. 토픽은 미리 만든다(`auto.create.topics.enable=false`). 데이터 파이프라인에서 "파일 도착 → 처리" 트리거의 표준 패턴이고, 이 레포의 kafka 주제 브로커(`kafka_default` 네트워크) 를 그대로 쓴다.

## 헷갈렸던 점 / 함정
- 타깃 설정은 재시작 없이는 "없는 타깃" 이라 `mc event add` 가 실패한다. 테스트는 `ensure_notify_target` 으로 설정이 다를 때만 set+restart 하고 설정을 서버에 남긴다.
- 수신기는 호스트의 docker bridge 게이트웨이(`172.17.0.1`) 에 바인딩하고 컨테이너는 `host.docker.internal`(compose `extra_hosts: host-gateway`) 로 닿는다. 타깃이 죽어 있다가 살아나면 재전송에 몇 초가 걸리므로 바로 안 와도 `wait_for`.
- `listen_bucket_notification` 은 스트림이 열리기 전에 넣은 객체의 이벤트를 못 받아 영원히 기다린다. put 은 타이머/스레드로 뒤에 한다.
- 이벤트는 비동기라 순서는 보통 요청 순서지만 보장은 아니다(여기선 다 순서대로 왔다). 같은 객체의 순서가 중요하면 `sequencer` 로 정렬한다.
- Kafka 타깃은 MinIO 컨테이너가 브로커 네트워크에 있어야 한다(`docker network connect kafka_default learn-minio`, 픽스처가 한다).

## 오해 → 실제 (테스트로 확인)
- **오해**: `mc admin config set notify_webhook:…` 하면 바로 `mc event add` 를 할 수 있다.
  **실제**: 재시작해야 ARN 이 생긴다. 설정 자체는 저장되지만 `config get` 도 재시작 전엔 "no target". (`test_webhook_target_and_prefix_suffix_filter`)
- **오해**: 배치 삭제(DeleteObjects) 는 Record 여러 개를 한 POST 에 담아 보낸다.
  **실제**: 키마다 POST 한 건, Record 하나. (`test_event_types_via_s3_api_configuration`)
- **오해**: 버저닝 버킷의 삭제 이벤트도 `ObjectRemoved:Delete` 다.
  **실제**: `ObjectRemoved:DeleteMarkerCreated` 이고 versionId 가 들어 있다. (`test_listen_bucket_notification_needs_no_target`)

## 대응 테스트
- [tests/test_09_events.py](../tests/test_09_events.py) (Kafka 테스트는 kafka 주제의 브로커 `127.0.0.1:19092` 가 없으면 skip)

## 참고
- MinIO 알림(소스 README): https://github.com/minio/minio/blob/RELEASE.2025-10-15T17-29-55Z/docs/bucket/notifications/README.md
- 이벤트 종류/설정(아카이브 문서): https://github.com/minio/docs/blob/main/source/administration/monitoring/bucket-notifications.rst , https://github.com/minio/docs/blob/main/source/reference/minio-mc/mc-event-add.rst
- webhook/Kafka 설정 키: https://github.com/minio/docs/blob/main/source/reference/minio-server/settings/notifications/webhook-service.rst , https://github.com/minio/docs/blob/main/source/reference/minio-server/settings/notifications/kafka.rst
- S3 이벤트 메시지 구조: https://docs.aws.amazon.com/AmazonS3/latest/userguide/notification-content-structure.html
- ListenBucketNotification: https://github.com/minio/minio-py/blob/master/docs/API.md#listen_bucket_notification
