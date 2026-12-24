terraform {
  required_version = ">= 1.17.0"
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 6.22.0" } # 6.23+ 는 S3 버킷 태그를 S3 Control(계정ID.호스트) 로 조회해 mock 에선 안 된다
  }
}

variable "project" {
  type    = string
  default = "learn-pipeline"
}

# 엔드포인트/자격 증명은 환경변수(AWS_ENDPOINT_URL, AWS_ACCESS_KEY_ID ...) 로 moto 를 가리킨다.
# skip_* 는 mock 이 흉내 내지 못하는 계정/리전 검증을 건너뛴다. 실제 AWS 에선 provider 블록이 region 만 남는다.
provider "aws" {
  region                      = "us-east-1"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_region_validation      = true
  s3_use_path_style           = true
  default_tags {
    tags = { project = var.project, managed_by = "terraform" }
  }
}

data "aws_caller_identity" "me" {}

# --- S3: 원천 데이터 버킷 (버전관리는 별도 리소스) ---
resource "aws_s3_bucket" "raw" {
  bucket        = "${var.project}-raw-${data.aws_caller_identity.me.account_id}"
  force_destroy = true # 객체(버전 포함)가 있어도 destroy 때 비우고 지운다. 운영 버킷엔 보통 안 켠다.
}

resource "aws_s3_bucket_versioning" "raw" {
  bucket = aws_s3_bucket.raw.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_object" "sample" {
  bucket = aws_s3_bucket.raw.id
  key    = "landing/sample.csv"
  source = "${path.module}/sample.csv"
  etag   = filemd5("${path.module}/sample.csv") # 내용이 바뀌면 다시 올린다
}

# --- SQS: 새 객체 이벤트 큐 + S3 → SQS 알림 ---
resource "aws_sqs_queue" "events" {
  name                       = "${var.project}-events"
  visibility_timeout_seconds = 60
}

data "aws_iam_policy_document" "queue" {
  statement {
    principals {
      type        = "Service"
      identifiers = ["s3.amazonaws.com"]
    }
    actions   = ["sqs:SendMessage"]
    resources = [aws_sqs_queue.events.arn]
    condition {
      test     = "ArnEquals"
      variable = "aws:SourceArn"
      values   = [aws_s3_bucket.raw.arn]
    }
  }
}

resource "aws_sqs_queue_policy" "events" {
  queue_url = aws_sqs_queue.events.id
  policy    = data.aws_iam_policy_document.queue.json
}

resource "aws_s3_bucket_notification" "raw" {
  bucket = aws_s3_bucket.raw.id
  queue {
    queue_arn     = aws_sqs_queue.events.arn
    events        = ["s3:ObjectCreated:*"]
    filter_prefix = "landing/"
  }
  depends_on = [aws_sqs_queue_policy.events]
}

# --- IAM: 파이프라인 실행 역할 (버킷 읽기 + 큐 소비) ---
data "aws_iam_policy_document" "assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["lambda.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "pipeline" {
  name               = "${var.project}-role"
  assume_role_policy = data.aws_iam_policy_document.assume.json
}

data "aws_iam_policy_document" "pipeline" {
  statement {
    sid       = "ReadRaw"
    actions   = ["s3:GetObject", "s3:ListBucket"]
    resources = [aws_s3_bucket.raw.arn, "${aws_s3_bucket.raw.arn}/*"]
  }
  statement {
    sid       = "ConsumeEvents"
    actions   = ["sqs:ReceiveMessage", "sqs:DeleteMessage"]
    resources = [aws_sqs_queue.events.arn]
  }
}

resource "aws_iam_role_policy" "pipeline" {
  name   = "pipeline"
  role   = aws_iam_role.pipeline.id
  policy = data.aws_iam_policy_document.pipeline.json
}

# --- DynamoDB: 처리 체크포인트 테이블 ---
resource "aws_dynamodb_table" "checkpoints" {
  name         = "${var.project}-checkpoints"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "source"
  range_key    = "partition"
  attribute {
    name = "source"
    type = "S"
  }
  attribute {
    name = "partition"
    type = "S"
  }
}

output "account_id" {
  value = data.aws_caller_identity.me.account_id
}

output "bucket" {
  value = aws_s3_bucket.raw.id
}

output "queue_url" {
  value = aws_sqs_queue.events.id
}

output "role_arn" {
  value = aws_iam_role.pipeline.arn
}

output "pipeline_policy_json" {
  value = data.aws_iam_policy_document.pipeline.json
}
