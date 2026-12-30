# 10장 raft 클러스터 노드 3. vault-1 을 먼저 init 하고 2/3 은 retry_join 으로 합류한 뒤 같은 unseal 키로 연다.
ui            = true
disable_mlock = true
api_addr      = "http://vault-3:8200"
cluster_addr  = "http://vault-3:8201"
log_level     = "info"

listener "tcp" {
  address     = "0.0.0.0:8200"
  tls_disable = true
}

storage "raft" {
  path    = "/vault/file"
  node_id = "vault-3"
  retry_join { leader_api_addr = "http://vault-1:8200" }
  retry_join { leader_api_addr = "http://vault-2:8200" }
  retry_join { leader_api_addr = "http://vault-3:8200" }
}
