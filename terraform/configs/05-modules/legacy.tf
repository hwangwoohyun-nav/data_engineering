# 리팩터링 전: 루트에 직접 둔 리소스. 테스트가 legacy.tf.after 로 바꿔 모듈로 옮긴다.
resource "local_file" "legacy" {
  filename = "${local.out}/legacy.txt"
  content  = "legacy\n"
}
