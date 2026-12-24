# command = plan: 실제 리소스를 만들지 않고 계획만 검사한다

run "defaults_render_size_1" {
  command = plan

  assert {
    condition     = local_file.report.content == "size=1"
    error_message = "기본값이면 size=1 이어야 한다: ${local_file.report.content}"
  }
}

run "size_out_of_range_is_rejected" {
  command = plan
  variables {
    size = 11
  }
  expect_failures = [var.size] # 이 변수의 validation 이 실패해야 성공
}

run "dev_with_big_size_fails_precondition" {
  command = plan
  variables {
    size = 7
  }
  expect_failures = [local_file.report] # precondition 실패
}

run "prod_allows_big_size" {
  command = plan
  variables {
    env  = "prod"
    size = 7
  }
  assert {
    condition     = endswith(local_file.report.filename, "report-prod.txt")
    error_message = "prod 파일명이 아니다"
  }
}

run "check_failure_can_be_expected" {
  command = plan
  variables {
    env  = "prod"
    size = 9
  }
  expect_failures = [check.size_is_small] # check 실패도 기대할 수 있다
}
