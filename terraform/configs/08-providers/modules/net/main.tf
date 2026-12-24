terraform {
  required_providers {
    docker = {
      source                = "kreuzwerker/docker"
      configuration_aliases = [docker] # 호출자가 providers = { docker = ... } 로 넘겨야 한다
    }
  }
}

variable "name" {
  type = string
}

resource "docker_network" "this" {
  name = "${var.name}-net"
}

output "name" {
  value = docker_network.this.name
}
