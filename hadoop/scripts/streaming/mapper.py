#!/usr/bin/env python3
"""wordcount 맵: 줄 → (단어 \t 1). 환경 변수로 split 정보를 받아 첫 줄에 같이 찍는다 (어느 맵이 어떤 입력을 받았는지 보려고)."""
import os
import sys

if os.environ.get("LEARN_TAG_SPLIT") == "1":
    print(f"__split__\t{os.environ.get('mapreduce_map_input_file', '?')}:{os.environ.get('mapreduce_map_input_start', '?')}")
for line in sys.stdin:
    for word in line.split():
        print(f"{word}\t1")
