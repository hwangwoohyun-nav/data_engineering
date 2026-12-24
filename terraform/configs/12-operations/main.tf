terraform {
  required_version = ">= 1.17.0"
  required_providers {
    local = { source = "hashicorp/local", version = "~> 2.9" }
  }
}

variable "env" {
  type = string
}

variable "workers" {
  type    = number
  default = 2
}

variable "db_password" {
  type      = string
  sensitive = true
  default   = "p@ss"
}

variable "sleep" {
  type    = number
  default = 0
}

locals {
  out = "${abspath(path.module)}/out/${var.env}"
}

resource "local_file" "config" {
  filename = "${local.out}/app.conf"
  content  = "env=${var.env}\nworkers=${var.workers}\npassword=${var.db_password}\n" # 민감값이 섞이면 전체가 sensitive
}

resource "local_file" "worker" {
  count    = var.workers
  filename = "${local.out}/worker-${count.index}.txt"
  content  = "worker ${count.index} of ${var.env}"
}

# -parallelism 실험용: sleep 초 만큼 걸리는 리소스 3개 (서로 의존 없음)
resource "terraform_data" "slow" {
  count = var.sleep > 0 ? 3 : 0
  input = var.sleep
  provisioner "local-exec" {
    command = "sleep ${var.sleep}"
  }
}

output "config_path" {
  value = local_file.config.filename
}

output "worker_count" {
  value = length(local_file.worker)
}
