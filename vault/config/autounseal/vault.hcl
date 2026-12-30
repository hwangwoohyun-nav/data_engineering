# 11장: 다른 Vault(learn-vault) 의 transit 키로 자동 unseal 되는 노드. 토큰은 환경 변수 VAULT_TOKEN(compose 가 LEARN_VAULT_SEAL_TOKEN 을 넣는다).
ui            = false
disable_mlock = true
api_addr      = "http://vault-autounseal:8200"
cluster_addr  = "http://vault-autounseal:8201"
log_level     = "info"
enable_unauthenticated_access = ["rekey", "generate-root"]   # recovery 키로 generate-root/rekey 를 토큰 없이 (2.0 부터 기본 인증 필요)

listener "tcp" {
  address     = "0.0.0.0:8200"
  tls_disable = true
}

storage "raft" {
  path    = "/vault/file"
  node_id = "vault-autounseal"
}

seal "transit" {
  address         = "http://vault:8200"
  disable_renewal = "false"
  key_name        = "autounseal"
  mount_path      = "transit-seal/"
  tls_skip_verify = "true"
}
