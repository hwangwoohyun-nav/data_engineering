# 14장: Vault 설정을 코드로 — 마운트/정책/AppRole/KV 를 Terraform vault 프로바이더로 만든다.
# 비밀이 state 에 남는 경로(data_json) 와 남지 않는 경로(data_json_wo write-only, ephemeral) 를 나란히 둔다.
# 테스트가 VAULT_ADDR/VAULT_TOKEN 환경 변수와 -var 로 접두사를 준다.
terraform {
  required_version = ">= 1.11"
  required_providers {
    vault = { source = "hashicorp/vault", version = "~> 5.0" }
  }
}

provider "vault" {}            # VAULT_ADDR / VAULT_TOKEN 환경 변수

variable "prefix" { type = string }
variable "db_password" {
  type      = string
  sensitive = true
  ephemeral = true             # 변수 값도 state/plan 에 남지 않게
}

resource "vault_mount" "kv" {
  path    = "${var.prefix}-kv"
  type    = "kv"
  options = { version = "2" }
}

# (a) state 에 평문으로 남는 비밀: data_json
resource "vault_kv_secret_v2" "plain" {
  mount     = vault_mount.kv.path
  name      = "plain"
  data_json = jsonencode({ api_key = "in-state-123" })
}

# (b) write-only: Vault 엔 쓰지만 state 엔 값이 없다. 바꾸려면 *_wo_version 을 올린다
resource "vault_kv_secret_v2" "wo" {
  mount                = vault_mount.kv.path
  name                 = "wo"
  data_json_wo         = jsonencode({ password = var.db_password })
  data_json_wo_version = 1
}

resource "vault_policy" "pipeline" {
  name   = "${var.prefix}-pipeline"
  policy = <<-EOT
    path "${vault_mount.kv.path}/data/*" { capabilities = ["read"] }
  EOT
}

resource "vault_auth_backend" "approle" {
  type = "approle"
  path = "${var.prefix}-approle"
}

resource "vault_approle_auth_backend_role" "pipeline" {
  backend        = vault_auth_backend.approle.path
  role_name      = "pipeline"
  token_policies = [vault_policy.pipeline.name]
  token_ttl      = 600
}

# (c) ephemeral: 이미 있는 비밀을 plan 때 읽기만 하고 state/plan 에 안 남긴다. 루트 모듈에선 ephemeral output 이 금지라
#     (Ephemeral outputs are not allowed in context of a root module) write-only 속성이나 provider 설정에만 쓸 수 있다.
#     plan 시점에 열리므로 이 config 가 만드는 비밀은 못 읽는다(nil) → 바깥에서 미리 넣어 둔 seed 를 읽어 관리 마운트에 복사한다.
variable "seed_mount" { type = string }
variable "seed_name"  { type = string }

ephemeral "vault_kv_secret_v2" "seed" {
  mount = var.seed_mount
  name  = var.seed_name
}

resource "vault_kv_secret_v2" "copy" {
  mount                = vault_mount.kv.path
  name                 = "copy"
  data_json_wo         = jsonencode({ api_key = ephemeral.vault_kv_secret_v2.seed.data.api_key })
  data_json_wo_version = 1
}

output "role_id" { value = vault_approle_auth_backend_role.pipeline.role_id }
output "kv_path" { value = vault_mount.kv.path }
