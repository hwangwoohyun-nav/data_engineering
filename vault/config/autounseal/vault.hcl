# 11장: 다른 Vault(learn-vault) 의 transit 키로 자동 unseal 되는 노드. 토큰은 환경 변수 VAULT_TRANSIT_SEAL_TOKEN.
ui            = false
disable_mlock = true
api_addr      = "http://vault-autounseal:8200"
cluster_addr  = "http://vault-autounseal:8201"
log_level     = "info"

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
