# mock_provider: 프로바이더 없이 (파일을 만들지 않고) computed 값은 가짜로 채운다

mock_provider "local" {}

override_resource {
  target = local_file.report
  values = {
    content_sha256 = "deadbeef"
  }
}

run "mocked_apply_touches_nothing" {
  assert {
    condition     = !fileexists(output.report)
    error_message = "mock 인데 파일이 생겼다"
  }
  assert {
    condition     = output.sha == "deadbeef" # override_resource 의 값
    error_message = "override 값이 아니다: ${output.sha}"
  }
  assert {
    condition     = local_file.report.content == "size=1" # 설정값은 그대로
    error_message = "설정값이 바뀌었다"
  }
}
