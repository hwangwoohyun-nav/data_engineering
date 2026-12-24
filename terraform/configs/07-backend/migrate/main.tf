# 처음엔 백엔드 블록 없이(로컬 state) 시작한다. 테스트가 backend.tf 를 추가하고 init -migrate-state 한다.
resource "terraform_data" "x" {
  input = "migrate me"
}
