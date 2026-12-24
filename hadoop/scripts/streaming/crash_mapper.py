#!/usr/bin/env python3
"""입력에 'boom' 이 있으면 비정상 종료한다 (태스크 실패 → 재시도 → 잡 실패)."""
import sys

for line in sys.stdin:
    if "boom" in line:
        sys.stderr.write("boom! giving up\n")
        sys.exit(7)
    for word in line.split():
        print(f"{word}\t1")
