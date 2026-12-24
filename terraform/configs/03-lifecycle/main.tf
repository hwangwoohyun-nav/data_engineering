terraform {
  required_version = ">= 1.17.0"
  required_providers {
    local = { source = "hashicorp/local", version = "~> 2.9" }
  }
}

variable "content" {
  type    = string
  default = "v1"
}

variable "trigger" {
  type    = string
  default = "t1"
}

locals {
  out = "${abspath(path.module)}/out"
}

# 값을 참조하지 않지만 순서를 강제: 명시적 의존성
resource "terraform_data" "first" {
  input = "first"
}

resource "terraform_data" "second" {
  input      = "second"
  depends_on = [terraform_data.first]
}

# 암묵적 의존성: 값을 참조
resource "local_file" "plain" {
  filename = "${local.out}/plain.txt"
  content  = "${var.content} after ${terraform_data.second.output}\n"
}

# replace 순서를 뒤집는다: 새 것을 먼저 만들고 옛 것을 지운다
resource "local_file" "cbd" {
  filename = "${local.out}/cbd-${var.content}.txt"
  content  = var.content
  lifecycle {
    create_before_destroy = true
  }
}

# 밖에서(또는 변수로) 바뀐 content 를 무시한다
resource "local_file" "ignored" {
  filename = "${local.out}/ignored.txt"
  content  = var.content
  lifecycle {
    ignore_changes = [content]
  }
}

# trigger 가 바뀌면 이 파일도 다시 만든다
resource "terraform_data" "trigger" {
  input = var.trigger
}

resource "local_file" "triggered" {
  filename = "${local.out}/triggered.txt"
  content  = "static"
  lifecycle {
    replace_triggered_by = [terraform_data.trigger]
  }
}

# 지우려 하면 오류
resource "local_file" "protected" {
  filename = "${local.out}/protected.txt"
  content  = "keep me"
  lifecycle {
    prevent_destroy = true
  }
}

# 1.16: destroy 때 실제 객체는 두고 state 에서만 뺀다
resource "local_file" "kept" {
  filename = "${local.out}/kept.txt"
  content  = "left behind"
  lifecycle {
    destroy = false
  }
}
