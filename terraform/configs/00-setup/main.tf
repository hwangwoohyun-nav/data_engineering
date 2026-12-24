terraform {
  required_version = ">= 1.17.0"
  required_providers {
    local = {
      source  = "hashicorp/local"
      version = "~> 2.9"
    }
  }
}

output "paths" {
  value = {
    cwd    = path.cwd
    root   = path.root
    module = path.module
  }
}
