# 12. Hadoop/HDFS Kerberos

**한 줄 요약**: `hadoop.security.authentication=kerberos` 면 NameNode/DataNode 는 keytab 으로 스스로 로그인하고, 클라이언트는 RPC 의 SASL/GSSAPI 로 NN 에 인증한다. 프린시펄은 `auth_to_local` 규칙을 거쳐 HDFS 사용자 이름이 되고(슈퍼유저 = NN 을 띄운 프린시펄의 매핑 이름), DataNode 는 블록 요청을 **블록 액세스 토큰 + SASL 데이터 전송 보호** 로 믿는다. HTTP 쪽(WebHDFS/JMX) 은 SPNEGO 이고, 티켓이 없는 프로세스는 NN 이 발급한 **위임 토큰** 으로 인증한다.

## 핵심 개념
- **데몬 로그인** (`test_secure_daemons`): 로그에 `Login successful for user nn/hdfs@LEARN.LOCAL using keytab file hdfs.keytab`. 한 keytab 에 `nn/hdfs`, `dn/hdfs`, `HTTP/hdfs`, `HTTP/localhost` 를 넣고 `dfs.web.authentication.kerberos.principal=*`(keytab 의 HTTP/* 전부) 로 둔다. `_HOST` 대신 고정 이름을 썼다(컨테이너 hostname `hdfs`, 광고 주소 `localhost`). JMX 도 `hadoop.http.filter.initializers=AuthenticationFilterInitializer` 뒤라 인증 없이는 401, `kinit -kt` + `curl --negotiate` 로 본다. 비특권 포트 DataNode 의 필수 조합: `dfs.data.transfer.protection` + `dfs.http.policy=HTTPS_ONLY` + `dfs.block.access.token.enable=true`.
- **CLI 와 티켓 없음** (`test_cli_kerberos_and_no_ticket`): `KRB5CCNAME` 의 TGT 로 `hdfs dfs` 가 동작하고 감사 로그(stdout) 에 `ugi=alice@LEARN.LOCAL (auth:KERBEROS) … cmd=create … proto=rpc`. 티켓이 없으면 NN 이 제시한 메커니즘 중 아무것도 못 써 `Client cannot authenticate via:[TOKEN, KERBEROS]`.
- **auth_to_local** (`test_auth_to_local`): `hadoop org.apache.hadoop.security.HadoopKerberosName <principal>…` 으로 매핑을 미리 본다. `RULE:[2:$1@$0]([nd]n@LEARN.LOCAL)s/.*/hdfs/` 로 nn/dn 이 `hdfs`(슈퍼유저), admin/admin 도 `hdfs`, `RULE:[1:$1@$0](bob@LEARN.LOCAL)s/.*/robert/` 로 bob 은 `robert` — 소유자·권한 검사(`Permission denied: user=robert`) 모두 그 이름. `DEFAULT` 는 기본 realm 만 받아 `alice@OTHER.LOCAL` 은 `NoMatchingRule`.
- **데이터 전송 보호** (`test_data_transfer_protection`): DN 은 `dfs.data.transfer.protection=privacy` 라 블록 스트림 앞에 SASL(DIGEST-MD5, 비밀은 블록 액세스 토큰) 핸드셰이크를 기대한다. 클라이언트가 설정을 비우면 DN 로그 `Failed to read expected SASL data transfer protection handshake … InvalidMagicNumberException: Received 1c50d1 instead of deadbeef` 이고 클라이언트엔 `could only be written to 0 of the 1 minReplication nodes`. QOP 를 낮게(`authentication`) 주면 `DIGEST-MD5: No common protection layer between client and server`. 클라이언트도 같은 QOP 를 설정해야 한다.
- **WebHDFS SPNEGO** (`test_webhdfs_spnego`): `https://localhost:19871/webhdfs/v1` 에 requests-gssapi 로 401 Negotiate → 200 + `hadoop.auth` 쿠키(`u=alice&p=alice@LEARN.LOCAL&t=kerberos…`). `user.name=` 은 무시되고 401(`simple.anonymous.allowed=false`). 감사 로그는 짧은 이름 + `proto=webhdfs`. 읽기/쓰기는 307 로 `https://localhost:9865`(DataNode) 로 보내며 NN 이 URL 에 `delegation=` 토큰을 넣어 주므로 DN 요청엔 SPNEGO 가 없다(DN 은 그 토큰으로 `ugi=alice (auth:TOKEN) proto=rpc` 로 NN 에 다시 간다).
- **위임 토큰** (`test_delegation_tokens`): `GETDELEGATIONTOKEN&renewer=alice` 로 받아 `delegation=` 파라미터만으로 인증(`auth:TOKEN`). 갱신은 renewer 만(`robert tries to renew a token … 403`), 갱신하면 `renew-interval`(30초) 만큼 연장, 취소하면 `can't be found in cache`, 갱신 없이 30초 지나면 `Token has expired … expected renewal time`. CLI 는 `hdfs fetchdt --renewer alice <file>` + `hadoop dtutil print`, 티켓 없는 프로세스는 `HADOOP_TOKEN_FILE_LOCATION=<file>` 로 쓴다(13장 Spark executor 가 이 방식).

## 실습 순서
```bash
cd kerberos && scripts/hdfs-keytab.sh          # 프린시펄 4개 keytab + 자체 서명 keystore/cert.pem (.kerberos/hdfs/)
docker compose --profile hdfs up -d --wait hdfs  # NN RPC 19820 / HTTPS 19871, DN HTTPS 9865 / 데이터 9866
docker exec learn-kdc-hdfs sh -c 'echo learn-user-pw0 | kinit alice && hdfs dfs -ls /'
kinit alice && curl --cacert .kerberos/hdfs/cert.pem --negotiate -u : 'https://localhost:19871/webhdfs/v1/?op=GETHOMEDIRECTORY'
docker exec learn-kdc-hdfs hadoop org.apache.hadoop.security.HadoopKerberosName bob@LEARN.LOCAL
uv run pytest tests/test_12_hadoop_hdfs.py -v     # 약 1분 (토큰 만료 대기)
```

## 헷갈렸던 점 / 함정
- 비특권 포트 DataNode 는 SASL 을 켜도 `dfs.http.policy=HTTPS_ONLY` 가 아니면 `Cannot start secure DataNode due to incorrect config` 로 안 뜬다 → `ssl-server.xml`(keystore) 이 필요하다. 이 자체 서명 cert 는 SAN 에 localhost/hdfs/127.0.0.1 을 넣어 호스트 requests 의 `verify=cert.pem` 과 DN 리다이렉트가 통과한다.
- NN 과 DN 을 한 컨테이너에 두고 `dfs.datanode.hostname=localhost` 로 광고했다. 호스트와 컨테이너 모두 `localhost:9865/9866` 으로 DN 에 닿는다(`registration.ip-hostname-check=false`).
- apache/hadoop 이미지의 `envtoconf.py` 는 `CORE-SITE.XML_<key>` 환경 변수를 한 줄씩 XML 로 바꾼다. 여러 줄 값은 못 쓰므로 `auth_to_local` 규칙은 공백으로 이어 한 줄로 쓴다(파서는 공백 구분을 받는다). compose 의 `$1` 은 `$$1`.
- 감사 로그의 ugi 는 경로에 따라 다르다: RPC 는 `alice@LEARN.LOCAL`, WebHDFS 는 `alice`, 토큰 인증은 `(auth:TOKEN)`. `GETHOMEDIRECTORY` 는 감사 로그에 남지 않는다(NN 연산이 아니다).
- 위임 토큰 만료 메시지는 CLI 와 WebHDFS 가 같다(`Token  has expired … expected renewal time`). `dtutil print` 의 Exp date 는 max-lifetime 쪽이다.
- 컨테이너 안에 MIT kinit 이 있어 `echo pw | kinit -c /tmp/cc-<user>` 로 사용자별 캐시를 만들고 `docker exec -e KRB5CCNAME=` 로 고른다.

## 오해 → 실제 (테스트로 확인)
- **오해**: WebHDFS 의 DataNode 리다이렉트도 SPNEGO 로 다시 인증한다.
  **실제**: NN 이 리다이렉트 URL 에 `delegation=` 토큰을 넣고, DN 은 그 토큰으로 처리한다. (`test_webhdfs_spnego`)
- **오해**: 클라이언트는 DN 의 QOP 를 자동으로 따라간다.
  **실제**: 클라이언트 설정이 없거나 낮으면 핸드셰이크가 깨진다(deadbeef / No common protection layer). (`test_data_transfer_protection`)
- **오해**: 위임 토큰 갱신은 토큰 소유자면 누구나 한다.
  **실제**: 발급 때 지정한 renewer 만. 소유자 alice 가 renewer 이고 bob(robert) 은 403. (`test_delegation_tokens`)

## 대응 테스트
- [tests/test_12_hadoop_hdfs.py](../tests/test_12_hadoop_hdfs.py)

## 참고
- Hadoop in Secure Mode(auth_to_local, 데이터 전송 보호, HTTPS_ONLY 요건): https://hadoop.apache.org/docs/current/hadoop-project-dist/hadoop-common/SecureMode.html
- HDFS 권한과 슈퍼유저: https://hadoop.apache.org/docs/current/hadoop-project-dist/hadoop-hdfs/HdfsPermissionsGuide.html
- WebHDFS 인증과 위임 토큰 API: https://hadoop.apache.org/docs/current/hadoop-project-dist/hadoop-hdfs/WebHDFS.html#Authentication
- HTTP SPNEGO 인증 설정: https://hadoop.apache.org/docs/current/hadoop-project-dist/hadoop-common/HttpAuthentication.html
- `hdfs fetchdt`/`hadoop dtutil`: https://hadoop.apache.org/docs/current/hadoop-project-dist/hadoop-common/CommandsManual.html#dtutil
