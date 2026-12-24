terraform {
  required_version = ">= 1.17.0"
  required_providers {
    random = { source = "hashicorp/random", version = "~> 3.9" }
  }
  # 부분 설정: bucket/key/region 등은 `init -backend-config=...` 로 준다.
  # 엔드포인트/자격 증명은 AWS_ENDPOINT_URL / AWS_ACCESS_KEY_ID 환경변수로.
  backend "s3" {}
}

variable "slow" {
  type    = bool
  default = false
}

resource "random_pet" "name" {}

resource "terraform_data" "slow" {
  count = var.slow ? 1 : 0
  provisioner "local-exec" {
    command = "sleep 4"
  }
}

output "pet" {
  value = random_pet.name.id
}

output "workspace" {
  value = terraform.workspace
}
