# 단일 노드 server 모드. dev 모드와 달리 init/unseal 이 필요하고 데이터가 raft(/vault/file) 에 남는다.
ui            = true
disable_mlock = true                       # 2.x 는 raft 저장소에 mlock 설정을 명시해야 기동한다 (컨테이너라 끈다)
api_addr      = "http://vault:8200"
cluster_addr  = "http://vault:8201"
log_level     = "info"

listener "tcp" {
  address     = "0.0.0.0:8200"
  tls_disable = true                       # 학습용. 실제로는 TLS 필수
  telemetry { unauthenticated_metrics_access = true }   # 09장 /v1/sys/metrics 를 토큰 없이
}

storage "raft" {
  path    = "/vault/file"
  node_id = "vault-main"
}

telemetry {
  prometheus_retention_time = "60s"
  disable_hostname          = true
}
