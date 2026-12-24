terraform {
  required_version = ">= 1.17.0"
  required_providers {
    local  = { source = "hashicorp/local", version = "~> 2.9" }
    random = { source = "hashicorp/random", version = "~> 3.9" }
  }
}

variable "greeting" {
  type    = string
  default = "hello"
}

# 블록 구조: <블록 종류> "<타입>" "<이름>" { 인자 = 값 }
resource "random_pet" "name" {
  length = 2
}

resource "local_file" "hello" {
  filename = "${abspath(path.module)}/out/${random_pet.name.id}.txt" # random_pet 참조 → 암묵적 의존성. path.module 은 "." 이라 abspath 로
  content  = "${var.greeting} ${random_pet.name.id}\n"
}

output "pet" {
  value = random_pet.name.id
}

output "file" {
  value = local_file.hello.filename
}
