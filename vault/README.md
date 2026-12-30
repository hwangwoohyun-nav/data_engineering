# HashiCorp Vault

한 줄 요약: **비밀(secret) 을 중앙에서 만들고·빌려주고·거둬들이는 서버**. 정적 비밀(KV) 저장을 넘어 DB 계정·인증서·암호화 키를 **수명(lease) 이 있는 동적 비밀**로 발급하고, 누가 무엇을 썼는지 감사 로그로 남긴다. 데이터 파이프라인이 쓰는 DB 비밀번호·S3 키·Kafka 자격 증명·PII 암호화가 전부 여기 걸려 있어서, "토큰이 왜 만료됐지 / 누가 이 비밀을 읽었지 / 봉인됐는데 어떻게 열지" 를 알아야 한다.

- 버전: 서버 `hashicorp/vault:2.2.3` (BUSL 1.1 커뮤니티 에디션, `docker-compose.yml` 로 고정), CLI 2.2.3 (`~/.local/bin/vault`), 클라이언트 `hvac 2.4.0` (`pyproject.toml`/uv.lock 으로 고정), Python 3.12. 15장 비교용 OpenBao 2.7.4.
- CLI 설치:
  ```bash
  V=2.2.3; cd /tmp && curl -sSO https://releases.hashicorp.com/vault/$V/vault_${V}_linux_amd64.zip \
    && curl -sSO https://releases.hashicorp.com/vault/$V/vault_${V}_SHA256SUMS \
    && grep linux_amd64.zip vault_${V}_SHA256SUMS | sha256sum -c - \
    && unzip -oq vault_${V}_linux_amd64.zip && install -m 755 vault ~/.local/bin/vault
  ```
- 띄우기: `cp .env.example .env && scripts/up.sh` — server 모드(dev 모드 아님) + raft 저장소 단일 노드 `127.0.0.1:18200` 과 05장용 PostgreSQL `:15481` 을 띄우고, 최초 1회 `operator init`(Shamir 3 조각/임계 2) 과 unseal 을 한다. unseal 키와 루트 토큰은 `.vault/init.json`(gitignore). UI: http://127.0.0.1:18200/ui
  - 10장 클러스터: `scripts/up.sh --profile cluster` (`18201~18203`, 키는 `.vault/cluster-init.json`). 11장 auto-unseal 노드(`18204`) 와 15장 OpenBao(`18210`) 는 테스트가 프로필로 직접 띄운다. 없으면 그 장만 skip
  - 내리기: `docker compose --profile '*' down -v` (볼륨을 지우면 다음 `up.sh` 가 다시 init 한다 → `.vault/*.json` 도 지운다)
- 테스트: `uv sync && uv run pytest` (서버가 없거나 봉인돼 있으면 skip). 마운트/정책/토큰은 `learn-` 접두어로 만들고 끝나면 지운다. 봉인·rekey 같은 실험은 끝에 되돌린다.
- 공식 문서: https://developer.hashicorp.com/vault/docs , API: https://developer.hashicorp.com/vault/api-docs , CLI: https://developer.hashicorp.com/vault/docs/commands , hvac: https://python-hvac.org/en/stable/

## 목차

네 묶음으로 간다. **코어 모델** (00~03: 아키텍처/seal, 토큰, 정책, KV) → **인증과 동적 비밀** (04~08: 인증 메서드/Identity, database 엔진, lease/wrapping, transit, PKI) → **운영** (09~12: 감사/텔레메트리, raft HA, seal/rekey/auto-unseal, Agent/Proxy) → **연계와 비교** (13~15: Kubernetes, 데이터 엔지니어링 연계, 운영 한도/OpenBao 비교).

| # | 노트 | 배우는 것 | 핵심 질문 | 상태 |
|---|------|-----------|-----------|------|
| 00 | [환경과 아키텍처](notes/00-setup.md) | dev vs server 모드, 설정 파일(listener/storage raft/api_addr), `operator init`(Shamir 조각/임계) → unseal → 루트 토큰, barrier(저장소엔 암호문만), `sys/health` 상태 코드(200/429/472/473/501/503)·`sys/seal-status`, seal 하면 모든 요청 503, CLI = API = hvac(모두 HTTP, `X-Vault-Token`), 기본 마운트(`sys/`, `identity/`, `cubbyhole/`, `token/`), `-format=json`/`-output-curl-string` | 봉인된 Vault 는 디스크에 무엇을 갖고 있나? | ✅ |
| 01 | [토큰](notes/01-tokens.md) | service(`hvs.`) vs batch(`hvb.`) 토큰, accessor 로 조회/폐기, TTL/`explicit_max_ttl`/renew 증분 상한, 부모-자식 트리와 연쇄 폐기, orphan, `num_uses`, periodic 토큰, 토큰 role, `token_bound_cidrs`, `lookup-self`, 마운트 tune 의 default/max lease TTL | 부모 토큰을 폐기하면 자식이 만든 비밀도 사라지나? | ✅ |
| 02 | [ACL 정책](notes/02-policies.md) | capability(create/read/update/patch/delete/list/sudo/deny), 경로 glob `*`/`+`, 가장 긴 접두사 우선·deny 승리, `default`/`root` 정책, `sys/capabilities-self`, 파라미터 제약(allowed/denied/required_parameters), `sudo` 경로, 정책 병합(토큰 여러 정책), 정책이 없는 경로는 거부 | 정책 두 개가 충돌하면 누가 이기나? | ✅ |
| 03 | [KV secrets engine v1/v2](notes/03-kv.md) | v1(덮어쓰기) vs v2(버전/metadata), `data/`·`metadata/`·`delete/`·`undelete/`·`destroy/` API 경로와 정책, soft delete vs destroy, 버전 읽기, `cas`/`cas_required`, `max_versions`/`delete_version_after`, `patch`(JSON merge), `subkeys`, `custom_metadata`, hvac `secrets.kv.v2`, CLI `kv` 가 경로를 바꾸는 방식 | `kv delete` 한 비밀은 정말 사라졌나? | ✅ |
| 04 | [인증 메서드와 Identity](notes/04-auth-identity.md) | userpass, AppRole(role_id/secret_id, pull 모드, `secret_id_num_uses`/ttl, bound CIDR, wrapped secret_id), 로그인 → 토큰 정책, Identity entity/alias/group(두 인증 메서드 → 한 entity), `identity_policies` 병합, 템플릿 정책(`{{identity.entity.name}}`), entity disable, 인증 메서드 tune | AppRole 의 secret_id 는 비밀번호와 무엇이 다른가? | ✅ |
| 05 | [동적 비밀: database](notes/05-database.md) | database 엔진 + PostgreSQL 연결(`{{username}}` 템플릿), 동적 role(creation/revocation statements, TTL) → `creds` 가 만드는 실제 PG 역할, lease 만료/revoke 시 DROP, `rotate-root`(설정 비밀번호 폐기), static role(`rotation_period`, `rotate-role`), `username_template`, `sys/leases/lookup`, `allowed_roles`, `reset` | 동적 계정의 lease 를 revoke 하면 열려 있던 연결은? | ✅ |
| 06 | [Lease, Cubbyhole, Response Wrapping](notes/06-leases-wrapping.md) | `lease_id`/`lease_duration`/`renewable`, `sys/leases/renew`(max_ttl 상한)/`revoke`/`revoke-prefix`/`revoke-force`/`tidy`, 토큰 폐기 → 그 토큰의 lease 연쇄 폐기, cubbyhole(토큰 전용, 부모도 못 봄), `-wrap-ttl` → 1회용 wrapping 토큰, `sys/wrapping/lookup`/`unwrap`(두 번째 400)/`rewrap`/`wrap`, `creation_path` 로 변조 탐지 | wrapping 토큰을 중간에서 가로채면 들키나? | ✅ |
| 07 | [Transit (encryption as a service)](notes/07-transit.md) | 키 종류, `encrypt`/`decrypt`(base64, `vault:v1:`), `rotate` → 옛 버전 복호화 유지, `min_decryption_version`, `rewrap`, datakey(봉투 암호화), HMAC/sign/verify, convergent + derived(context), batch, `exportable`/`deletion_allowed`, backup/restore, `auto_rotate_period`, 암호화만 되는 정책 | 키를 rotate 하면 옛 암호문은 못 읽나? | ✅ |
| 08 | [PKI](notes/08-pki.md) | root CA(internal) → intermediate CSR/sign/set-signed, role(allowed_domains/allow_subdomains/max_ttl), `issue` → 체인 검증(cryptography), TTL 상한(role·CA 만료), 허용 안 된 도메인 거부, revoke → CRL, issuer 여러 개/default, `config/urls`, tidy, 발급 인증서로 HTTPS 서버 띄워 CA 로 검증 | 인증서 TTL 은 누가 깎나? | ✅ |
| 09 | [감사 로그와 텔레메트리](notes/09-audit-telemetry.md) | file audit device, request/response 엔트리 구조, 비밀값은 HMAC(`sys/audit-hash` 로 대조), `hmac_accessor`, 모든 audit device 가 실패하면 요청 자체가 실패(socket device + 수신기 중단), `elide_list_responses`, `sys/metrics?format=prometheus`, `sys/internal/counters`(client 수), `sys/host-info`/`in-flight-req`/`monitor` | 감사 로그에 비밀번호가 찍히나? | ✅ |
| 10 | [Raft 통합 저장소와 HA](notes/10-raft-ha.md) | 3 노드 raft(`retry_join`), `operator raft list-peers`/autopilot, 리더/standby(`sys/leader`, `sys/ha-status`), standby 로 보낸 요청의 forwarding, 리더 kill → 선출, `operator step-down`, 노드 재시작 = 봉인, 스냅샷 save/restore(쓴 데이터 되돌아감), remove-peer, `operator members` | 리더가 죽는 동안 쓴 비밀은 어디로 가나? | ✅ |
| 11 | [Seal: Shamir, rekey, rotate, auto-unseal](notes/11-seal-rekey-autounseal.md) | `operator seal`(sudo) → 503 → 조각 2개로 unseal(`-reset`), `operator rekey`(3/2 → 5/3, nonce 절차, 옛 키 무효), `operator rotate`(barrier 키 term, `sys/key-status`), `operator generate-root`(OTP), transit auto-unseal 노드(recovery key, 재시작 뒤 자동 unseal, 상위 Vault 봉인 시 실패), seal 마이그레이션 | unseal 키와 recovery 키는 무엇이 다른가? | ✅ |
| 12 | [Vault Agent 와 Proxy](notes/12-agent-proxy.md) | auto-auth(AppRole + wrapped secret_id, `remove_secret_id_file_after_reading`), token sink, template(KV → 파일, `static_secret_render_interval`, 비밀 변경 → 재렌더), `exec`/`env_template`, API proxy + `use_auto_auth_token`, lease 캐시(DB creds 두 번 요청 → 하나), `exit_after_auth`, `vault proxy` | 앱은 Vault 토큰을 몰라도 되나? | ✅ |
| 13 | [Kubernetes 연계](notes/13-kubernetes.md) | Helm 차트로 kind 에 Vault(+injector), kubernetes 인증 메서드(SA JWT → TokenReview → 토큰, role 의 SA/namespace 바인딩), 다른 SA 는 거부, Agent Injector 애노테이션 → 사이드카가 `/vault/secrets/` 렌더, Vault Secrets Operator `VaultStaticSecret` → k8s Secret 동기화, 비밀 변경 → 갱신 | 파드는 Vault 에 무엇으로 자기를 증명하나? | ✅ |
| 14 | [데이터 엔지니어링 연계](notes/14-data-engineering.md) | hvac 클라이언트 패턴(재시도/타임아웃/토큰 갱신 스레드), 파이프라인이 동적 DB 계정을 빌려 쓰고 반납(psycopg), KV 를 env 로 주입하는 dbt/CLI 패턴(`kv get -field`), Terraform vault 프로바이더(정책·AppRole·KV 를 코드로, state 에 남는 비밀 vs ephemeral), Airflow Vault secrets backend(airflow 주제) | 파이프라인은 비밀을 언제 받고 언제 돌려주나? | ✅ |
| 15 | [운영 한도와 OpenBao 비교](notes/15-operations-openbao.md) | rate limit quota(429·`Retry-After`), lease count quota(Enterprise 여부), 마운트 tune(TTL·`audit_non_hmac_*`·`listing_visibility`), `sys/remount`, 플러그인 카탈로그/deprecation, `sys/version-history`, 버전 업그레이드 절차, namespace/control group/HSM 은 Enterprise, OpenBao 2.7(MPL, `bao` CLI, namespace CE) 에 같은 hvac 코드, 클라우드 KMS/Secrets Manager 와 비교 | Vault CE 로 안 되는 것은 무엇인가? | ✅ |

## 노트

| # | 노트 | 테스트 |
|---|------|--------|
| 00 | [환경과 아키텍처: dev vs server 모드, init/unseal, barrier](notes/00-setup.md) | [test_00_setup.py](tests/test_00_setup.py) |
| 01 | [토큰: service/batch, accessor, TTL/renew, 부모-자식 트리, role](notes/01-tokens.md) | [test_01_tokens.py](tests/test_01_tokens.py) |
| 02 | [ACL 정책: capability, glob, 우선순위, 파라미터 제약, sudo](notes/02-policies.md) | [test_02_policies.py](tests/test_02_policies.py) |
| 03 | [KV secrets engine v1/v2](notes/03-kv.md) | [test_03_kv.py](tests/test_03_kv.py) |
| 04 | [인증 메서드와 Identity: userpass, AppRole, entity/alias/group](notes/04-auth-identity.md) | [test_04_auth_identity.py](tests/test_04_auth_identity.py) |
| 05 | [동적 비밀: database secrets engine + PostgreSQL](notes/05-database.md) | [test_05_database.py](tests/test_05_database.py) |
| 06 | [Lease, Cubbyhole, Response Wrapping](notes/06-leases-wrapping.md) | [test_06_leases_wrapping.py](tests/test_06_leases_wrapping.py) |
| 07 | [Transit (encryption as a service)](notes/07-transit.md) | [test_07_transit.py](tests/test_07_transit.py) |
| 08 | [PKI secrets engine](notes/08-pki.md) | [test_08_pki.py](tests/test_08_pki.py) |
| 09 | [감사 로그와 텔레메트리](notes/09-audit-telemetry.md) | [test_09_audit_telemetry.py](tests/test_09_audit_telemetry.py) |
| 10 | [Raft 통합 저장소와 HA](notes/10-raft-ha.md) | [test_10_raft_ha.py](tests/test_10_raft_ha.py) |
| 11 | [Seal: Shamir, rekey, rotate, generate-root, auto-unseal, seal 마이그레이션](notes/11-seal-rekey-autounseal.md) | [test_11_seal_rekey_autounseal.py](tests/test_11_seal_rekey_autounseal.py) |
| 12 | [Vault Agent 와 Proxy](notes/12-agent-proxy.md) | [test_12_agent_proxy.py](tests/test_12_agent_proxy.py) |
| 13 | [Kubernetes 연계](notes/13-kubernetes.md) | [test_13_kubernetes.py](tests/test_13_kubernetes.py) |
| 14 | [데이터 엔지니어링 연계](notes/14-data-engineering.md) | [test_14_data_engineering.py](tests/test_14_data_engineering.py) |
| 15 | [운영 한도와 OpenBao 비교](notes/15-operations-openbao.md) | [test_15_operations_openbao.py](tests/test_15_operations_openbao.py) |
