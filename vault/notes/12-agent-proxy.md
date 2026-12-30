# 12 Vault Agent 와 Proxy

한 줄 요약: **앱은 Vault 토큰을 몰라도 된다.** Agent 가 대신 로그인(auto-auth) 해서 토큰을 sink 파일에 두고 갱신하며, 비밀을 파일(template)·환경 변수(env_template + exec)·HTTP(API proxy, `use_auto_auth_token`) 로 넘겨 준다. 비밀이 바뀌면 재렌더/재시작하고, lease 가 있는 응답(DB creds) 은 캐시해 같은 요청을 Vault 에 다시 보내지 않는다.

대응 테스트: [tests/test_12_agent_proxy.py](../tests/test_12_agent_proxy.py) (6개; 호스트 `vault agent`/`vault proxy` subprocess, 설정 예시 [config/agent/agent.hcl.example](../config/agent/agent.hcl.example))

## 핵심 개념

### auto-auth (AppRole)
```hcl
auto_auth {
  method "approle" { mount_path = "auth/<path>"  config = { role_id_file_path, secret_id_file_path,
      remove_secret_id_file_after_reading = true, secret_id_response_wrapping_path = "auth/<path>/role/agent/secret-id" } }
  sink "file" { config = { path = "./token" } }
}
```
- role_id 는 파일에 상주(앱 배포 정보), secret_id 는 **response-wrapped 토큰**으로 한 번만 전달(6장). Agent 가 unwrap 해서 로그인 → sink 에 토큰(`meta.role_name`, 로그인 경로 `auth/<path>/login`) → 토큰 갱신(`renewed auth token`) 은 Agent 몫.
- `remove_secret_id_file_after_reading`(기본 true) 는 읽은 즉시 파일 삭제. 같은 wrapping 토큰으로 두 번째 Agent 는 `wrapping token is not valid or does not exist`.
- `secret_id_response_wrapping_path` 를 주면 wrapping 토큰의 `creation_path` 를 검증한다. `sys/wrapping/wrap` 으로 만든 가짜를 끼워 넣으면 로그에 **`SECURITY: unable to validate wrapping token creation path: expected=… found=sys/wrapping/wrap`** 를 남기고 로그인하지 않는다(중간자 탐지).
- `exit_after_auth = true`: sink 에 쓰고 종료코드 0 으로 끝난다(init 컨테이너·CI 패턴).

### template
consul-template 문법: `{{ with secret "kv/data/app" }}{{ .Data.data.password }} {{ .Data.metadata.version }}{{ end }}`. `destination`/`perms`(0600)/`command`(렌더될 때마다 실행, 첫 렌더 포함).
- KV 같은 **static secret 은 `template_config.static_secret_render_interval`(기본 5m) 마다 다시 읽어** 바뀌었으면 재렌더 + command 재실행. 내용이 같으면 파일을 다시 쓰지 않는다(mtime 유지). lease 가 있는 동적 비밀은 lease 만료에 맞춰 갱신.
- `exit_on_retry_failure` 로 Vault 를 못 읽을 때 죽을지 결정.

### env_template + exec
`env_template "APP_TOKEN" { contents = "{{ with secret … }}" }` + `exec { command = [...], restart_on_secret_changes = "always", restart_stop_signal = "SIGTERM" }`. 비밀은 **자식 프로세스의 환경 변수로만** 존재(디스크에 파일 없음). 값이 바뀌면 SIGTERM 으로 끝내고 새 환경으로 다시 띄운다(`stop t-1` → `start t-2`).

### API proxy + cache
`listener "tcp"` + `api_proxy { use_auto_auth_token = true }` + `cache {}`.
- 토큰 헤더 없이 Agent 에 요청하면 Agent 토큰을 붙여 Vault 로 보낸다(권한은 Agent 토큰 정책 그대로 → 정책 밖 403). 클라이언트가 자기 토큰을 주면 그 토큰을 쓴다(`use_auto_auth_token=true` 는 "없을 때만"; `"force"` 면 항상 Agent 토큰).
- 캐시는 **lease/renewable 응답만**: 같은 토큰의 같은 요청이면 `returning cached dynamic secret response` 로 같은 lease_id·username. Vault 쪽 lease 는 하나. Agent 가 lease 를 갱신(`initiating renewal`). KV 응답은 `pass-through response; secret not renewable` → 바뀌면 바로 보인다. Agent 를 거쳐 `sys/leases/revoke` 하면 `evicting index from cache` 로 빠지고 다음 요청은 새 계정.
- 2.x Agent 는 기동 로그에 **api_proxy 가 deprecated, `vault proxy` 로 옮기라**고 경고한다. `vault proxy` 는 auto-auth + api_proxy + cache 만 있고 **template/exec 블록은 오류 없이 조용히 무시**된다(렌더 파일이 안 생길 뿐).

## 헷갈렸던 점 / 함정
- 호스트 CLI 가 `~/.vault-token` 을 읽지 않도록 Agent 프로세스에 빈 HOME 을 준다.
- Agent 에 `-log-level=debug` 를 줘야 캐시 히트/evict 같은 동작이 로그로 보인다. 실패 원인(wrapping 검증 등) 도 로그에만 있다(앱 쪽 sink 파일은 그냥 안 생긴다).
- `vault proxy` 에 템플릿을 넣는 실수는 조용히 넘어간다 — 파일이 안 생기면 Agent 로 띄웠는지 확인.
- `requests` 로 리스너 대기할 때 연결 거부 예외를 `wait_for` 가 삼키지 않으므로 try/except 헬퍼로 감싼다.

## 오해 → 실제
- 오해: `vault proxy` 는 template 블록을 거부한다(기동 실패). → 실제: 오류·경고 없이 무시하고 뜬다.
- 오해: 캐시 히트 로그는 `returning cached response` 다. → 실제: `returning cached dynamic secret response`(동적 비밀만 캐시).

(auto-auth/sink/파일 삭제/wrapping 1회성·creation_path 검증/template 재렌더/exec 재시작/use_auto_auth_token/캐시 lease 공유·revoke evict/exit_after_auth 는 예측대로.)

## 참고
- Vault Agent: https://developer.hashicorp.com/vault/docs/agent-and-proxy/agent , auto-auth AppRole: https://developer.hashicorp.com/vault/docs/agent-and-proxy/autoauth/methods/approle
- template: https://developer.hashicorp.com/vault/docs/agent-and-proxy/agent/template , exec/env_template: https://developer.hashicorp.com/vault/docs/agent-and-proxy/agent/process-supervisor
- API proxy/캐시: https://developer.hashicorp.com/vault/docs/agent-and-proxy/agent/apiproxy , https://developer.hashicorp.com/vault/docs/agent-and-proxy/agent/caching
- Vault Proxy: https://developer.hashicorp.com/vault/docs/agent-and-proxy/proxy
