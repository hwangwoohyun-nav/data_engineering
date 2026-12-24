"""`.env` 의 LEARN_TRINO_<USER>_PASSWORD 로 bcrypt 비밀번호 파일(.trino/secure/password.db)을 만든다.
Trino 의 file 인증은 `$2y$` 접두사만 받으므로 python bcrypt 의 `$2b$` 를 바꿔 쓴다 (같은 알고리즘)."""
import pathlib
import sys

import bcrypt

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2] / "tests"))
from conftest import HERE, load_dotenv  # noqa: E402

env = load_dotenv()
out = HERE / ".trino" / "secure" / "password.db"
out.parent.mkdir(parents=True, exist_ok=True)
lines = []
for user in ("alice", "bob"):
    pw = env[f"LEARN_TRINO_{user.upper()}_PASSWORD"].encode()
    h = bcrypt.hashpw(pw, bcrypt.gensalt(rounds=10)).decode().replace("$2b$", "$2y$", 1)
    lines.append(f"{user}:{h}")
out.write_text("\n".join(lines) + "\n")
print(f"wrote {out} ({len(lines)} users)")
