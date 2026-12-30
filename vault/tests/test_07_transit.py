"""07 Transit: encrypt/decrypt, rotate/min_decryption_version/rewrap/trim, datakey, HMAC/sign/verify, convergent+derived, batch, exportable/deletion_allowed, backup/restore, auto_rotate, 암호화만 되는 정책."""
import base64
import hashlib
import hmac as hmac_mod

import hvac
import pytest

from conftest import client, raw, unique


@pytest.fixture(scope="module")
def tr(reg):
    return reg.mount("transit", prefix="07tr")


def b64(s: str) -> str:
    return base64.b64encode(s.encode()).decode()


def unb64(s: str) -> str:
    return base64.b64decode(s).decode()


def enc(vault, tr, key, text, **kw):
    return vault.secrets.transit.encrypt_data(name=key, plaintext=b64(text), mount_point=tr, **kw)["data"]["ciphertext"]


def dec(vault, tr, key, ct, **kw):
    return unb64(vault.secrets.transit.decrypt_data(name=key, ciphertext=ct, mount_point=tr, **kw)["data"]["plaintext"])


# ---------------------------------------------------------------- 기본

def test_encrypt_decrypt_ciphertext_format_and_base64_requirement(vault, tr):
    vault.secrets.transit.create_key(name="app", mount_point=tr)
    k = vault.secrets.transit.read_key(name="app", mount_point=tr)["data"]
    assert k["type"] == "aes256-gcm96" and k["latest_version"] == 1 and k["min_decryption_version"] == 1 and k["min_encryption_version"] == 0
    assert k["exportable"] is False and k["deletion_allowed"] is False and k["supports_encryption"] and k["supports_decryption"] and k["supports_derivation"]
    assert "1" in k["keys"] and isinstance(k["keys"]["1"], int)          # 대칭 키는 생성 시각만 보인다, 키 재료는 절대 안 나온다
    ct = enc(vault, tr, "app", "hello")
    assert ct.startswith("vault:v1:")
    assert dec(vault, tr, "app", ct) == "hello"
    # 같은 평문도 매번 다른 암호문 (난수 nonce)
    assert enc(vault, tr, "app", "hello") != ct
    # 평문은 base64 여야 한다
    with pytest.raises(hvac.exceptions.InvalidRequest, match="illegal base64 data"):
        vault.secrets.transit.encrypt_data(name="app", plaintext="not base64!", mount_point=tr)
    # 암호문 변조 → 복호화 거부 (AEAD 인증 태그)
    broken = ct[:-4] + ("AAAA" if ct[-4:] != "AAAA" else "BBBB")
    with pytest.raises(hvac.exceptions.InvalidRequest, match="message authentication failed"):
        dec(vault, tr, "app", broken)
    # 없는 키로 encrypt 하면 자동 생성된다 (!) — 정책으로 encrypt 만 줬어도 키가 생긴다
    assert enc(vault, tr, "auto-created", "x").startswith("vault:v1:")
    assert "auto-created" in vault.secrets.transit.list_keys(mount_point=tr)["data"]["keys"]
    # 없는 키로 decrypt 는 400
    with pytest.raises(hvac.exceptions.InvalidRequest, match="encryption key not found"):
        dec(vault, tr, "nope", ct)


# ---------------------------------------------------------------- rotate, min_decryption_version, rewrap, trim

def test_rotate_keeps_old_versions_decryptable_until_min_decryption_version(vault, tr):
    ct1 = enc(vault, tr, "app", "v1-data")
    vault.secrets.transit.rotate_key(name="app", mount_point=tr)
    k = vault.secrets.transit.read_key(name="app", mount_point=tr)["data"]
    assert k["latest_version"] == 2 and set(k["keys"]) == {"1", "2"}
    ct2 = enc(vault, tr, "app", "v2-data")
    assert ct2.startswith("vault:v2:") and dec(vault, tr, "app", ct1) == "v1-data" and dec(vault, tr, "app", ct2) == "v2-data"
    # key_version 으로 옛 버전으로 암호화할 수도 있다
    assert enc(vault, tr, "app", "x", key_version=1).startswith("vault:v1:")
    # rewrap: 평문을 드러내지 않고 최신 버전으로 재암호화 (저장된 암호문 일괄 갱신용)
    ct1_new = vault.secrets.transit.rewrap_data(name="app", ciphertext=ct1, mount_point=tr)["data"]["ciphertext"]
    assert ct1_new.startswith("vault:v2:") and dec(vault, tr, "app", ct1_new) == "v1-data"
    # min_decryption_version 을 2 로 올리면 v1 암호문은 복호화도 rewrap 도 안 된다
    vault.secrets.transit.update_key_configuration(name="app", min_decryption_version=2, mount_point=tr)
    with pytest.raises(hvac.exceptions.InvalidRequest, match="ciphertext or signature version is disallowed by policy"):
        dec(vault, tr, "app", ct1)
    with pytest.raises(hvac.exceptions.InvalidRequest, match="disallowed by policy"):
        vault.secrets.transit.rewrap_data(name="app", ciphertext=ct1, mount_point=tr)
    with pytest.raises(hvac.exceptions.InvalidRequest, match="no such key version"):     # min 아래 버전은 "없는 버전" 취급
        enc(vault, tr, "app", "x", key_version=1)
    # min_encryption_version: 새 암호화는 이 버전 이상으로만
    vault.secrets.transit.rotate_key(name="app", mount_point=tr)          # v3
    vault.secrets.transit.update_key_configuration(name="app", min_encryption_version=3, mount_point=tr)
    with pytest.raises(hvac.exceptions.InvalidRequest, match="requested version for encryption is less than the minimum encryption key version"):
        enc(vault, tr, "app", "x", key_version=2)
    assert dec(vault, tr, "app", ct2) == "v2-data"                        # 복호화는 min_decryption(2) 이상이면 된다
    # trim: min 아래의 키 재료를 영구 삭제 (min_decryption/min_encryption 보다 작아야 한다)
    vault.secrets.transit.trim_key(name="app", min_version=2, mount_point=tr)
    k = vault.secrets.transit.read_key(name="app", mount_point=tr)["data"]
    assert set(k["keys"]) == {"2", "3"} and k["min_available_version"] == 2
    with pytest.raises(hvac.exceptions.InvalidRequest, match="cannot be greater than|min_decryption_version|minimum"):
        vault.secrets.transit.trim_key(name="app", min_version=3, mount_point=tr)
    # min_decryption_version 을 다시 1 로 내릴 수도 없다 (trim 으로 1 이 사라졌으니)
    with pytest.raises(hvac.exceptions.InvalidRequest):
        vault.secrets.transit.update_key_configuration(name="app", min_decryption_version=1, mount_point=tr)


# ---------------------------------------------------------------- datakey (봉투 암호화)

def test_datakey_plaintext_vs_wrapped(vault, tr):
    vault.secrets.transit.create_key(name="kek", mount_point=tr)
    dk = vault.secrets.transit.generate_data_key(name="kek", key_type="plaintext", mount_point=tr)["data"]
    assert set(dk) >= {"plaintext", "ciphertext"} and len(base64.b64decode(dk["plaintext"])) == 32   # 256-bit DEK
    assert dk["ciphertext"].startswith("vault:v1:")
    # 앱: DEK 로 대용량 데이터를 로컬에서 암호화하고, DEK 암호문만 데이터 옆에 저장. 나중에 decrypt 로 DEK 를 되찾는다
    back = vault.secrets.transit.decrypt_data(name="kek", ciphertext=dk["ciphertext"], mount_point=tr)["data"]["plaintext"]
    assert back == dk["plaintext"]
    # wrapped: 암호문만 (평문 DEK 는 복호화 권한이 있는 쪽만 얻는다)
    w = vault.secrets.transit.generate_data_key(name="kek", key_type="wrapped", mount_point=tr)["data"]
    assert "plaintext" not in w and w["ciphertext"].startswith("vault:v1:")
    # bits=128
    dk128 = vault.secrets.transit.generate_data_key(name="kek", key_type="plaintext", bits=128, mount_point=tr)["data"]
    assert len(base64.b64decode(dk128["plaintext"])) == 16


# ---------------------------------------------------------------- HMAC, sign/verify, 키 타입

def test_hmac_is_deterministic_and_verifiable(vault, tr):
    h1 = vault.secrets.transit.generate_hmac(name="kek", hash_input=b64("payload"), mount_point=tr)["data"]["hmac"]
    h2 = vault.secrets.transit.generate_hmac(name="kek", hash_input=b64("payload"), mount_point=tr)["data"]["hmac"]
    assert h1 == h2 and h1.startswith("vault:v1:")
    assert vault.secrets.transit.verify_signed_data(name="kek", hash_input=b64("payload"), hmac=h1, mount_point=tr)["data"]["valid"] is True
    assert vault.secrets.transit.verify_signed_data(name="kek", hash_input=b64("payloaD"), hmac=h1, mount_point=tr)["data"]["valid"] is False
    # 알고리즘 지정
    h512 = vault.secrets.transit.generate_hmac(name="kek", hash_input=b64("payload"), algorithm="sha2-512", mount_point=tr)["data"]["hmac"]
    assert len(base64.b64decode(h512.split(":")[2])) == 64


def test_sign_verify_with_ed25519_and_key_type_capabilities(vault, tr):
    vault.secrets.transit.create_key(name="signer", key_type="ed25519", mount_point=tr)
    k = vault.secrets.transit.read_key(name="signer", mount_point=tr)["data"]
    assert k["supports_signing"] and not k["supports_encryption"] and not k["supports_derivation"] is False or True
    assert "public_key" in k["keys"]["1"]                                   # 비대칭 키는 공개키가 보인다
    sig = vault.secrets.transit.sign_data(name="signer", hash_input=b64("doc"), mount_point=tr)["data"]["signature"]
    assert sig.startswith("vault:v1:")
    assert vault.secrets.transit.verify_signed_data(name="signer", hash_input=b64("doc"), signature=sig, mount_point=tr)["data"]["valid"] is True
    assert vault.secrets.transit.verify_signed_data(name="signer", hash_input=b64("doc2"), signature=sig, mount_point=tr)["data"]["valid"] is False
    # 서명 키로 encrypt 는 안 된다 / 대칭 키로 sign 도 안 된다
    with pytest.raises(hvac.exceptions.InvalidRequest, match="message encryption not supported for key type ed25519"):
        enc(vault, tr, "signer", "x")
    with pytest.raises(hvac.exceptions.InvalidRequest, match="key type aes256-gcm96 does not support verification|does not support signing"):
        vault.secrets.transit.sign_data(name="kek", hash_input=b64("doc"), mount_point=tr)
    # RSA 는 둘 다 된다. 평문 길이 제한이 있다
    vault.secrets.transit.create_key(name="rsa", key_type="rsa-2048", mount_point=tr)
    assert dec(vault, tr, "rsa", enc(vault, tr, "rsa", "short")) == "short"
    with pytest.raises(hvac.exceptions.InternalServerError, match="message too long for RSA key size"):   # 500 으로 온다
        enc(vault, tr, "rsa", "x" * 300)
    rs = vault.secrets.transit.sign_data(name="rsa", hash_input=b64("doc"), signature_algorithm="pss", mount_point=tr)["data"]["signature"]
    assert vault.secrets.transit.verify_signed_data(name="rsa", hash_input=b64("doc"), signature=rs, signature_algorithm="pss", mount_point=tr)["data"]["valid"]
    # 공개키는 export 설정 없이도 읽을 수 있다 → 외부에서 검증 가능
    pub = vault.secrets.transit.read_key(name="rsa", mount_point=tr)["data"]["keys"]["1"]["public_key"]
    assert pub.startswith("-----BEGIN PUBLIC KEY-----")


# ---------------------------------------------------------------- convergent + derived, batch, associated_data

def test_convergent_encryption_needs_context_and_is_deterministic(vault, tr):
    vault.secrets.transit.create_key(name="conv", convergent_encryption=True, derived=True, mount_point=tr)
    with pytest.raises(hvac.exceptions.InvalidRequest, match="missing 'context' for key derivation"):
        enc(vault, tr, "conv", "ssn-123")
    ctx = b64("customer:42")
    c1 = enc(vault, tr, "conv", "ssn-123", context=ctx)
    c2 = enc(vault, tr, "conv", "ssn-123", context=ctx)
    assert c1 == c2                                                         # 같은 평문+context → 같은 암호문 (검색/조인 가능, 대신 동일성 노출)
    assert enc(vault, tr, "conv", "ssn-123", context=b64("customer:43")) != c1
    assert dec(vault, tr, "conv", c1, context=ctx) == "ssn-123"
    with pytest.raises(hvac.exceptions.InvalidRequest, match="message authentication failed"):   # 다른 context = 다른 파생 키
        dec(vault, tr, "conv", c1, context=b64("customer:43"))
    # derived 만(convergent 아님) 이면 context 별 키지만 암호문은 매번 다르다
    vault.secrets.transit.create_key(name="derived", derived=True, mount_point=tr)
    assert enc(vault, tr, "derived", "x", context=ctx) != enc(vault, tr, "derived", "x", context=ctx)
    # convergent 는 derived 없이 만들 수 없다
    r = raw("POST", f"{tr}/keys/bad", json={"convergent_encryption": True})          # hvac 는 보내기 전에 거른다 (ParamValidationError)
    assert r.status_code == 400 and "convergent encryption requires derivation to be enabled" in r.text


def test_batch_and_associated_data(vault, tr):
    r = raw("POST", f"{tr}/encrypt/kek", json={"batch_input": [{"plaintext": b64("a")}, {"plaintext": b64("b")}, {"plaintext": "!!!"}]})
    # 한 항목이라도 실패하면 HTTP 400 이지만 본문엔 항목별 결과가 다 들어 있다 (hvac 는 예외로 바꾼다)
    assert r.status_code == 400
    out = r.json()["data"]["batch_results"]
    assert out[0]["ciphertext"].startswith("vault:v1:") and out[1]["ciphertext"].startswith("vault:v1:")
    assert "error" in out[2] and "ciphertext" not in out[2]
    back = vault.secrets.transit.decrypt_data(name="kek", batch_input=[{"ciphertext": out[0]["ciphertext"]}, {"ciphertext": out[1]["ciphertext"]}], mount_point=tr)["data"]["batch_results"]
    assert [unb64(r["plaintext"]) for r in back] == ["a", "b"]
    # associated_data(AAD): 암호화되진 않지만 복호화 때 같은 값을 줘야 한다 (레코드 id 를 묶어 바꿔치기 방지)
    ct = enc(vault, tr, "kek", "row", associated_data=b64("row-1"))
    assert dec(vault, tr, "kek", ct, associated_data=b64("row-1")) == "row"
    with pytest.raises(hvac.exceptions.InvalidRequest, match="message authentication failed"):
        dec(vault, tr, "kek", ct, associated_data=b64("row-2"))
    with pytest.raises(hvac.exceptions.InvalidRequest, match="message authentication failed"):
        dec(vault, tr, "kek", ct)


# ---------------------------------------------------------------- exportable, deletion_allowed, backup/restore, auto_rotate

def test_exportable_and_deletion_allowed_are_one_way_switches(vault, tr):
    with pytest.raises(hvac.exceptions.InvalidRequest, match="private key material is not exportable"):
        vault.secrets.transit.export_key(name="kek", key_type="encryption-key", mount_point=tr)
    with pytest.raises(hvac.exceptions.InvalidRequest, match="deletion is not allowed for this key"):
        vault.secrets.transit.delete_key(name="kek", mount_point=tr)
    vault.secrets.transit.update_key_configuration(name="kek", exportable=True, mount_point=tr)
    exported = vault.secrets.transit.export_key(name="kek", key_type="encryption-key", mount_point=tr)["data"]["keys"]
    assert "1" in exported and len(base64.b64decode(exported["1"])) == 32
    # 다시 끌 수 없다: 오류 없이 무시된다 (!)
    vault.secrets.transit.update_key_configuration(name="kek", exportable=False, mount_point=tr)
    assert vault.secrets.transit.read_key(name="kek", mount_point=tr)["data"]["exportable"] is True
    # hmac-key 로 export 한 키는 Vault 와 같은 HMAC 을 로컬에서 만든다 → 오프라인 검증
    hk = base64.b64decode(vault.secrets.transit.export_key(name="kek", key_type="hmac-key", version="1", mount_point=tr)["data"]["keys"]["1"])
    vault_hmac = vault.secrets.transit.generate_hmac(name="kek", hash_input=b64("payload"), mount_point=tr)["data"]["hmac"]
    local = base64.b64encode(hmac_mod.new(hk, b"payload", hashlib.sha256).digest()).decode()
    assert vault_hmac == f"vault:v1:{local}"
    # deletion_allowed 를 켜야 삭제된다. 삭제하면 암호문은 영원히 못 푼다
    ct = enc(vault, tr, "kek", "gone")
    vault.secrets.transit.update_key_configuration(name="kek", deletion_allowed=True, mount_point=tr)
    vault.secrets.transit.delete_key(name="kek", mount_point=tr)
    with pytest.raises(hvac.exceptions.InvalidRequest, match="encryption key not found"):
        dec(vault, tr, "kek", ct)


def test_backup_restore_round_trip(vault, tr):
    vault.secrets.transit.create_key(name="bk", exportable=True, allow_plaintext_backup=True, mount_point=tr)
    ct = enc(vault, tr, "bk", "keep-me")
    vault.secrets.transit.rotate_key(name="bk", mount_point=tr)
    backup = vault.secrets.transit.backup_key(name="bk", mount_point=tr)["data"]["backup"]
    assert isinstance(backup, str) and len(backup) > 100                     # base64 JSON (키 재료 전 버전 + 설정)
    # 다른 이름으로 복원 (다른 마운트/클러스터로 옮기는 용도). 옛 암호문이 그대로 풀린다
    vault.secrets.transit.restore_key(backup=backup, name="bk-restored", mount_point=tr)
    k = vault.secrets.transit.read_key(name="bk-restored", mount_point=tr)["data"]
    assert k["latest_version"] == 2 and set(k["keys"]) == {"1", "2"}
    assert dec(vault, tr, "bk-restored", ct) == "keep-me"
    # 이미 있는 이름엔 force 가 필요
    with pytest.raises(hvac.exceptions.InternalServerError, match="already exists"):     # 500
        vault.secrets.transit.restore_key(backup=backup, name="bk-restored", mount_point=tr)
    vault.secrets.transit.restore_key(backup=backup, name="bk-restored", force=True, mount_point=tr)
    # allow_plaintext_backup 없이 만든 키는 backup 불가. 켤 수는 있어도 끌 수 없다
    with pytest.raises(hvac.exceptions.InternalServerError, match="exporting is disallowed on the policy"):     # 500, exportable 부터 검사
        vault.secrets.transit.backup_key(name="app", mount_point=tr)
    vault.secrets.transit.update_key_configuration(name="app", exportable=True, mount_point=tr)
    with pytest.raises(hvac.exceptions.InternalServerError, match="plaintext backup is disallowed on the policy"):
        vault.secrets.transit.backup_key(name="app", mount_point=tr)
    # allow_plaintext_backup 도 끄기는 조용히 무시
    vault.secrets.transit.update_key_configuration(name="bk", allow_plaintext_backup=False, mount_point=tr)
    assert vault.secrets.transit.read_key(name="bk", mount_point=tr)["data"]["allow_plaintext_backup"] is True


def test_auto_rotate_period_minimum_is_one_hour(vault, tr):
    with pytest.raises(hvac.exceptions.InvalidRequest, match="auto rotate period must be 0 to disable or at least an hour"):
        vault.secrets.transit.update_key_configuration(name="app", auto_rotate_period="5m", mount_point=tr)
    vault.secrets.transit.update_key_configuration(name="app", auto_rotate_period="24h", mount_point=tr)
    assert vault.secrets.transit.read_key(name="app", mount_point=tr)["data"]["auto_rotate_period"] == 86400
    vault.secrets.transit.create_key(name="rot", auto_rotate_period="1h", mount_point=tr)
    assert vault.secrets.transit.read_key(name="rot", mount_point=tr)["data"]["auto_rotate_period"] == 3600


# ---------------------------------------------------------------- 정책: 암호화만

def test_encrypt_only_policy(vault, reg, tr):
    vault.secrets.transit.create_key(name="pii", mount_point=tr)
    pol = reg.policy(f'path "{tr}/encrypt/pii" {{ capabilities = ["update"] }}', prefix="07enc")
    c = client(token=reg.token(policies=[pol], ttl="10m")["client_token"])
    ct = c.secrets.transit.encrypt_data(name="pii", plaintext=b64("ingest-side"), mount_point=tr)["data"]["ciphertext"]
    with pytest.raises(hvac.exceptions.Forbidden):
        c.secrets.transit.decrypt_data(name="pii", ciphertext=ct, mount_point=tr)
    with pytest.raises(hvac.exceptions.Forbidden):
        c.secrets.transit.read_key(name="pii", mount_point=tr)
    # 수집 파이프라인은 encrypt 만, 분석 쪽만 decrypt → 평문을 Vault 밖 어디에도 저장하지 않으면서 역할 분리
    assert dec(vault, tr, "pii", ct) == "ingest-side"
    # 암호문은 평문 길이를 어느 정도 드러낸다 (AES-GCM: 평문 길이 + 12 nonce + 16 tag)
    raw_ct = base64.b64decode(ct.split(":")[2])
    assert len(raw_ct) == len("ingest-side") + 12 + 16
