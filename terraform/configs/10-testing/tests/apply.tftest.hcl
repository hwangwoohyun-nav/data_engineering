# command 를 생략하면 apply: 실제로 만들고, run 이 끝나면 terraform test 가 알아서 destroy 한다

run "apply_writes_file" {
  variables {
    size = 3
  }
  assert {
    condition     = fileexists(output.report) && file(output.report) == "size=3"
    error_message = "파일이 없거나 내용이 다르다"
  }
  assert {
    condition     = length(output.sha) == 64
    error_message = "sha256 길이가 아니다"
  }
}

run "second_run_sees_first_runs_state" {
  variables {
    size = 4
  }
  assert {
    condition     = file(output.report) == "size=4" # 같은 state 를 이어받아 update 된다
    error_message = "두 번째 run 이 state 를 이어받지 못했다"
  }
}
