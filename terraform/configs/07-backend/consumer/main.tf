# 다른 설정(루트 07-backend)의 출력을 원격 state 에서 읽는다
variable "bucket" {
  type = string
}

variable "key" {
  type = string
}

data "terraform_remote_state" "producer" {
  backend = "s3"
  config = {
    bucket = var.bucket
    key    = var.key
    region = "us-east-1"
  }
}

output "producer_pet" {
  value = data.terraform_remote_state.producer.outputs.pet
}
