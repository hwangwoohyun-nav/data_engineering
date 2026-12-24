terraform {
  required_version = ">= 1.17.0"
  required_providers {
    local  = { source = "hashicorp/local", version = "~> 2.9" }
    random = { source = "hashicorp/random", version = "~> 3.9" }
  }
}

variable "content_b" {
  type    = string
  default = "b1"
}

locals {
  out = "${abspath(path.module)}/out"
}

resource "local_file" "a" {
  filename = "${local.out}/a.txt"
  content  = "a"
}

resource "local_file" "b" {
  filename = "${local.out}/b.txt"
  content  = var.content_b
}

resource "random_string" "token" {
  length  = 8
  special = false
}

output "token" {
  value = random_string.token.result
}

variable "slow" {
  type    = bool
  default = false
}

# 잠금 실험용: apply 가 5초 걸리게 한다 (provisioner 는 리소스 생성 뒤 한 번 실행)
resource "terraform_data" "slow" {
  count = var.slow ? 1 : 0
  provisioner "local-exec" {
    command = "sleep 5"
  }
}
