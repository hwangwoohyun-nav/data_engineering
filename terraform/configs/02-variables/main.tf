terraform {
  required_version = ">= 1.17.0"
}

variable "name" {
  type        = string
  description = "default 가 없으므로 반드시 값을 줘야 한다"
}

variable "env" {
  type    = string
  default = "dev"
  validation {
    condition     = contains(["dev", "prod"], var.env)
    error_message = "env 는 dev 또는 prod 여야 한다. 받은 값: ${var.env}"
  }
}

variable "size" {
  type    = number
  default = 1
}

variable "owner" {
  type    = string
  default = null # null 허용 (nullable 기본값 true)
}

variable "region" {
  type     = string
  default  = "ap-northeast-2"
  nullable = false # null 을 넘기면 default 로 대체
}

variable "settings" {
  type = object({
    port   = number
    debug  = optional(bool, false)
    labels = optional(list(string), [])
  })
  default = { port = 8080 }
}

variable "secret" {
  type      = string
  sensitive = true
  default   = "s3cr3t"
}

variable "old_name" {
  type       = string
  default    = null
  deprecated = "old_name 대신 name 을 쓰세요"
}

locals {
  full_name = "${var.name}-${var.env}"
  port      = var.settings.port
}

resource "terraform_data" "cfg" {
  input = {
    full_name = local.full_name
    port      = local.port
  }
}

output "full_name" {
  value = local.full_name
}

output "settings" {
  value = var.settings
}

output "size" {
  type  = number
  value = var.size
}

output "owner_or_default" {
  value = coalesce(var.owner, "nobody")
}

output "region" {
  value = var.region
}

output "secret" {
  value     = var.secret
  sensitive = true
}
