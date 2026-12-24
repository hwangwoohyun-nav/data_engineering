terraform {
  required_version = ">= 1.17.0"
  required_providers {
    local = { source = "hashicorp/local", version = "~> 2.9" }
  }
}

variable "env" {
  type    = string
  default = "dev"
  validation {
    condition     = contains(["dev", "prod"], var.env)
    error_message = "env 는 dev|prod"
  }
}

variable "size" {
  type    = number
  default = 1
  validation {
    condition     = var.size >= 1 && var.size <= 10
    error_message = "size 는 1..10 이어야 한다"
  }
}

locals {
  out = "${abspath(path.module)}/out"
}

resource "local_file" "report" {
  filename = "${local.out}/report-${var.env}.txt"
  content  = "size=${var.size}"

  lifecycle {
    # 변수 둘의 조합처럼 변수 하나의 validation 으론 못 적는 규칙
    precondition {
      condition     = var.env == "prod" || var.size <= 5
      error_message = "dev 에서는 size 가 5 이하여야 한다 (받은 값: ${var.size})"
    }
    # apply 뒤 결과값 검사 (self 참조)
    postcondition {
      condition     = self.content_sha256 != ""
      error_message = "파일 해시가 비어 있다"
    }
  }
}

# check: 실패해도 plan/apply 를 막지 않고 Warning 만 낸다 (terraform test 에서는 실패로 친다).
# 블록 안에 data 를 둘 수도 있지만, 그러면 plan 단계에선 값을 몰라 test 의 plan run 이 깨진다.
check "size_is_small" {
  assert {
    condition     = var.size <= 8
    error_message = "size 가 8 을 넘는다 (허용은 되지만 권장하지 않음): ${var.size}"
  }
}

output "report" {
  value = local_file.report.filename
}

output "sha" {
  value = local_file.report.content_sha256
}
