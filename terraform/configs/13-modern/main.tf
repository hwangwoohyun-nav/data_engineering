terraform {
  required_version = ">= 1.17.0"
  required_providers {
    aws    = { source = "hashicorp/aws", version = "~> 6.75" }
    random = { source = "hashicorp/random", version = "~> 3.9" }
  }
}

provider "aws" {
  region                      = "us-east-1"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_region_validation      = true
}

variable "rotation" {
  type    = number
  default = 1
}

# 1.10 ephemeral 변수: plan/state 에 절대 남지 않는다. write-only 인자나 provider 설정에만 쓸 수 있다.
variable "api_token" {
  type      = string
  ephemeral = true
  default   = "tok-default"
}

# ---------- ephemeral 리소스 (1.10): apply 중에만 존재, state 에 저장되지 않음 ----------
ephemeral "random_password" "db" {
  length  = 16
  special = false
}

resource "aws_secretsmanager_secret" "db" {
  name                    = "learn/db"
  recovery_window_in_days = 0
}

# write-only 인자 (1.11): 값이 state 에 안 남는다. *_wo_version 을 올려야 다시 쓴다.
resource "aws_secretsmanager_secret_version" "db" {
  secret_id                = aws_secretsmanager_secret.db.id
  secret_string_wo         = ephemeral.random_password.db.result
  secret_string_wo_version = var.rotation
}

resource "aws_secretsmanager_secret" "token" {
  name                    = "learn/api-token"
  recovery_window_in_days = 0
}

resource "aws_secretsmanager_secret_version" "token" {
  secret_id                = aws_secretsmanager_secret.token.id
  secret_string_wo         = var.api_token
  secret_string_wo_version = var.rotation
}

# terraform_data store (1.16): ephemeral 값을 state 에 "의도적으로" 보존. version 이 같으면 다시 안 쓴다.
resource "terraform_data" "db_password_keeper" {
  store {
    input     = ephemeral.random_password.db.result
    sensitive = true
    version   = var.rotation
  }
}

# ephemeral 로 비밀을 읽어(플랜/스테이트에 안 남김) 다른 write-only 인자로 복사
ephemeral "aws_secretsmanager_secret_version" "db_read" {
  secret_id  = aws_secretsmanager_secret.db.id
  depends_on = [aws_secretsmanager_secret_version.db]
}

resource "aws_secretsmanager_secret" "db_copy" {
  name                    = "learn/db-copy"
  recovery_window_in_days = 0
}

resource "aws_secretsmanager_secret_version" "db_copy" {
  secret_id                = aws_secretsmanager_secret.db_copy.id
  secret_string_wo         = ephemeral.aws_secretsmanager_secret_version.db_read.secret_string
  secret_string_wo_version = var.rotation
}

# ---------- action (1.14): CRUD 밖의 일회성 작업을 리소스 생명주기에 건다 ----------
resource "aws_sns_topic" "deploys" {
  name = "learn-deploys"
}

resource "aws_sqs_queue" "audit" {
  name = "learn-deploy-audit"
}

data "aws_iam_policy_document" "audit" {
  statement {
    principals {
      type        = "Service"
      identifiers = ["sns.amazonaws.com"]
    }
    actions   = ["sqs:SendMessage"]
    resources = [aws_sqs_queue.audit.arn]
  }
}

resource "aws_sqs_queue_policy" "audit" {
  queue_url = aws_sqs_queue.audit.id
  policy    = data.aws_iam_policy_document.audit.json
}

resource "aws_sns_topic_subscription" "audit" {
  topic_arn            = aws_sns_topic.deploys.arn
  protocol             = "sqs"
  endpoint             = aws_sqs_queue.audit.arn
  raw_message_delivery = true
}

action "aws_sns_publish" "deployed" {
  config {
    topic_arn = aws_sns_topic.deploys.arn
    subject   = "deploy"
    message   = "release rotation=${var.rotation}"
  }
}

resource "terraform_data" "release" {
  input = var.rotation
  lifecycle {
    action_trigger {
      events  = [after_create, after_update]
      actions = [action.aws_sns_publish.deployed]
    }
  }
  depends_on = [aws_sns_topic_subscription.audit]
}

# list 리소스 (1.14) 의 대상이 될 role
resource "aws_iam_role" "worker" {
  name               = "learn-worker"
  assume_role_policy = jsonencode({ Version = "2012-10-17", Statement = [{ Effect = "Allow", Action = "sts:AssumeRole", Principal = { Service = "lambda.amazonaws.com" } }] })
}

output "db_password_from_store" {
  value     = terraform_data.db_password_keeper.store.sensitive_output
  sensitive = true
}

output "queue_url" {
  value = aws_sqs_queue.audit.id
}
