#!/usr/bin/env bash
# 장 하나를 마무리한다: 그 장 테스트 통과 확인 → README 노트 표/상태 갱신 → 커밋 → (PUSH=1 이면) 푸시.
#   scripts/commit-chapter.sh NN "노트 제목" "slug" "커밋 메시지 본문" [기대 passed 수]
# 다른 세션이 같은 워킹트리를 쓰므로 aerospike/ 와 루트 README 의 내 행만 스테이징한다.
set -euo pipefail
NN=$1; TITLE=$2; SLUG=$3; MSG=$4; EXPECT=${5:-}
cd "$(dirname "$0")/.."
TEST="tests/test_${NN}_${SLUG//-/_}.py"
NOTE="notes/${NN}-${SLUG}.md"
[ -f "$TEST" ] && [ -f "$NOTE" ] || { echo "missing $TEST or $NOTE"; exit 1; }
out=$(uv run pytest "$TEST" -q 2>&1 | tail -3); echo "$out"
echo "$out" | grep -qE "^[0-9]+ passed" || { echo "tests not green"; exit 1; }
if [ -n "$EXPECT" ]; then echo "$out" | grep -q "^$EXPECT passed" || { echo "expected $EXPECT passed"; exit 1; }; fi
# README: 상태 ✅, 노트 표에 행 추가(없으면)
python3 - "$NN" "$TITLE" "$SLUG" <<'PY'
import re, sys
nn, title, slug = sys.argv[1:4]
p = "README.md"; s = open(p).read()
s = re.sub(rf"^(\| {nn} \| \[.*?\]\(notes/{nn}-.*?\) \|.*\|) ⬜ \|$", r"\1 ✅ |", s, flags=re.M)
row = f"| {nn} | [{title}](notes/{nn}-{slug}.md) | [test_{nn}_{slug.replace('-', '_')}.py](tests/test_{nn}_{slug.replace('-', '_')}.py) |\n"
if row not in s:
    s = s.rstrip("\n") + "\n" + row
open(p, "w").write(s)
PY
cd ..
git add aerospike
git commit -q -m "learn(aerospike): ${NN} ${TITLE} — ${MSG}

Co-Authored-By: Claude Fable 5.1 <noreply@anthropic.com>" && git log --oneline -1
if [ "${PUSH:-1}" = 1 ]; then
  for i in 1 2 3; do git push -q origin main && { echo pushed; break; } || { git fetch -q origin; git merge-base --is-ancestor HEAD origin/main && { echo "already on origin"; break; }; sleep 3; }; done
fi
