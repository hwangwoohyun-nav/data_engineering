terraform {
  required_version = ">= 1.17.0"
  required_providers {
    docker = { source = "kreuzwerker/docker", version = "~> 4.7" } # 레지스트리 네임스페이스가 hashicorp 가 아니다
    local  = { source = "hashicorp/local", version = "~> 2.9" }
    time   = { source = "hashicorp/time", version = "~> 0.14" }
  }
}

variable "name" {
  type    = string
  default = "learn-tf-08"
}

# 기본 프로바이더 설정과 alias 설정 (같은 데몬을 두 이름으로 — 실무에선 리전/계정이 다르다)
provider "docker" {
  host = "unix:///var/run/docker.sock"
}

provider "docker" {
  alias = "other"
  host  = "unix:///var/run/docker.sock"
}

resource "docker_image" "nginx" {
  name         = "nginx:1.27-alpine"
  keep_locally = true # destroy 때 이미지는 남긴다
}

# alias 프로바이더를 모듈에 넘긴다
module "net" {
  source = "./modules/net"
  name   = var.name
  providers = {
    docker = docker.other
  }
}

resource "docker_container" "web" {
  name  = var.name
  image = docker_image.nginx.image_id
  ports {
    internal = 80 # external 을 비우면 호스트 포트를 임의로 받는다
  }
  networks_advanced {
    name = module.net.name
  }
  env = ["LEARN=terraform"]
}

output "host_port" {
  value = docker_container.web.ports[0].external
}

output "container_id" {
  value = docker_container.web.id
}

output "network" {
  value = module.net.name
}

# 1.8+: 프로바이더가 정의한 함수 provider::<이름>::<함수>
output "year" {
  value = provider::time::rfc3339_parse("2026-12-24T09:00:00Z").year
}
