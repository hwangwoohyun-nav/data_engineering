terraform {
  required_providers {
    local = { source = "hashicorp/local", version = "~> 2.9" }
  }
}

variable "dir" {
  type = string
}

variable "name" {
  type = string
}

variable "content" {
  type    = string
  default = ""
}

resource "local_file" "this" {
  filename = "${var.dir}/${var.name}.txt"
  content  = var.content
}

output "path" {
  value = local_file.this.filename
}

output "filename" {
  value      = local_file.this.filename
  deprecated = "filename 대신 path 를 쓰세요"
}

output "sha" {
  value     = local_file.this.content_sha256
  sensitive = true
}
