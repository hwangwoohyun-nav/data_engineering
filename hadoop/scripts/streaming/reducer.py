#!/usr/bin/env python3
"""wordcount 리듀스: 정렬된 (키 \t 값) 줄을 연속으로 받는다. 키가 바뀌는 경계를 직접 처리한다.
LEARN_TRACE=1 이면 받은 줄 순서를 __trace__ 로 남긴다 (리듀서가 키를 '한 번에' 받는 게 아님을 보려고)."""
import os
import sys

# combiner 로 쓰일 때(맵 태스크 안, mapreduce_task_ismap=true) 는 trace 를 남기지 않는다 (리듀서 입력을 더럽히므로)
trace = os.environ.get("LEARN_TRACE") == "1" and os.environ.get("mapreduce_task_ismap") != "true"
current, total, order = None, 0, []
for line in sys.stdin:
    key, value = line.rstrip("\n").split("\t", 1)
    if trace:
        order.append(key)
    if key != current:
        if current is not None:
            print(f"{current}\t{total}")
        current, total = key, 0
    total += int(value)
if current is not None:
    print(f"{current}\t{total}")
if trace:
    print(f"__trace__\t{','.join(order)}")
