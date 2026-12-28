"""notes/00-architecture-setup.md 의 증거 (자리 표시자, 00장에서 채운다)."""
from conftest import api


def test_server_health():
    assert api("GET", "/health") is True
