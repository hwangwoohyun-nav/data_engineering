# terraform query 전용 파일: 기존 인프라를 나열한다 (state 에 넣지 않음)
list "aws_iam_role" "all" {
  provider = aws
}
