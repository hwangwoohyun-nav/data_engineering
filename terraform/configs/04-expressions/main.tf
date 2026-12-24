terraform {
  required_version = ">= 1.17.0"
  required_providers {
    local   = { source = "hashicorp/local", version = "~> 2.9" }
    archive = { source = "hashicorp/archive", version = "~> 2.8" }
  }
}

variable "names" {
  type    = list(string)
  default = ["a", "b", "c"]
}

variable "env" {
  type    = string
  default = "dev"
}

variable "files" {
  type    = map(string) # 파일명 → 내용
  default = { "x.txt" = "x", "y.txt" = "y" }
}

locals {
  out      = "${abspath(path.module)}/out"
  replicas = var.env == "prod" ? 3 : 1                         # 조건식
  upper    = { for n in var.names : n => upper(n) }             # map 을 만드는 for
  long     = [for n in var.names : n if length(n) > 0]          # 필터가 있는 for
  tags     = merge({ team = "data" }, { env = var.env })        # 함수
}

# count: 순서(인덱스)로 식별
resource "local_file" "by_count" {
  count    = length(var.names)
  filename = "${local.out}/count-${var.names[count.index]}.txt"
  content  = var.names[count.index]
}

# for_each: 키로 식별
resource "local_file" "by_each" {
  for_each = toset(var.names)
  filename = "${local.out}/each-${each.key}.txt"
  content  = each.value
}

# dynamic: map 원소 수만큼 source 블록을 만든다
data "archive_file" "bundle" {
  type        = "zip"
  output_path = "${local.out}/bundle.zip"
  dynamic "source" {
    for_each = var.files
    content {
      filename = source.key
      content  = source.value
    }
  }
}

resource "local_file" "rendered" {
  filename = "${local.out}/rendered.txt"
  content = templatefile("${path.module}/hosts.tftpl", {
    names = var.names
    env   = var.env
  })
}

output "replicas" {
  value = local.replicas
}

output "upper" {
  value = local.upper
}

output "count_files" {
  value = local_file.by_count[*].filename # splat: list 리소스에서 속성 뽑기
}

output "each_files" {
  value = [for f in local_file.by_each : f.filename] # for_each 리소스는 map 이라 for 로
}

output "tags_json" {
  value = jsonencode(local.tags)
}

output "bundle_sha" {
  value = data.archive_file.bundle.output_sha256
}
