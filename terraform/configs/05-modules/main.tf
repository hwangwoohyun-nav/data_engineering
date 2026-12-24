terraform {
  required_version = ">= 1.17.0"
  required_providers {
    local = { source = "hashicorp/local", version = "~> 2.9" }
  }
}

locals {
  out          = "${abspath(path.module)}/out"
  textfile_src = "./modules/textfile" # 1.15+: source 에 locals 사용 가능
}

module "greet" {
  source  = local.textfile_src
  dir     = local.out
  name    = "greet"
  content = "hello from module\n"
}

# 모듈도 for_each 로 여러 개
module "many" {
  source   = "./modules/textfile"
  for_each = toset(["x", "y"])
  dir      = local.out
  name     = each.key
  content  = "I am ${each.key}\n"
}

# 모듈 출력 → 다른 모듈 입력 (모듈 간 의존성)
module "index" {
  source  = "./modules/textfile"
  dir     = local.out
  name    = "index"
  content = join("\n", concat([module.greet.path], [for m in module.many : m.path]))
}

output "greet_path" {
  value = module.greet.path
}

output "many_paths" {
  value = { for k, m in module.many : k => m.path }
}

output "greet_sha" {
  value     = module.greet.sha
  sensitive = true # 모듈의 sensitive 출력을 받으면 여기도 sensitive 여야 한다
}
