"""notes/00-setup.md 의 증거: 바이너리/버전, 플러그인 캐시와 lock 파일, -chdir 와 path.*"""
import json
import os
import shutil
import subprocess
from pathlib import Path

from conftest import PLUGIN_CACHE, TERRAFORM, copy_config, init, outputs, tf

CONFIG = "00-setup"


def test_terraform_version_is_1_17(terraform_available):
    major, minor, _ = terraform_available.split(".")
    assert (int(major), int(minor)) >= (1, 17)
    v = json.loads(subprocess.run([TERRAFORM, "version", "-json"], capture_output=True, text=True).stdout)
    assert v["format_version"] == "1.0"      # 1.17 부터 version -json 에 format_version 이 생겼다
    assert v["platform"] == "linux_amd64"


def test_init_links_provider_from_plugin_cache(workdir):
    r = init(workdir)
    assert "Using hashicorp/local v2.9.1 from the shared cache directory" in r.stdout
    installed = workdir / ".terraform/providers/registry.terraform.io/hashicorp/local/2.9.1/linux_amd64"
    cached = PLUGIN_CACHE / "registry.terraform.io/hashicorp/local/2.9.1/linux_amd64"
    assert cached.is_dir()
    assert installed.is_symlink() and installed.resolve() == cached.resolve()


def test_init_without_lock_file_downloads_again(tmp_path):
    """lock 파일이 없으면 캐시가 있어도 레지스트리에서 다시 받아 검증한다 (1.4+ 의 lock 파일 보호).
    재다운로드는 캐시의 바이너리를 덮어쓰므로(다른 프로세스가 쓰고 있으면 'text file busy') 캐시 복사본으로 돌린다."""
    cache = tmp_path / "cache"
    shutil.copytree(PLUGIN_CACHE / "registry.terraform.io/hashicorp/local",
                    cache / "registry.terraform.io/hashicorp/local")
    wd = copy_config(CONFIG, tmp_path / "nolock")
    (wd / ".terraform.lock.hcl").unlink()
    r = init(wd, env={"TF_PLUGIN_CACHE_DIR": str(cache)})
    assert "from the shared cache directory" not in r.stdout
    assert "Installing hashicorp/local v2.9.1..." in r.stdout
    assert (wd / ".terraform.lock.hcl").exists()        # init 이 lock 파일을 새로 만든다


def test_chdir_changes_path_root_but_not_path_cwd(workdir, tmp_path):
    init(workdir)
    tf("apply", "-auto-approve", cwd=workdir)
    out = outputs(workdir)["paths"]
    assert out["root"] == "." and out["module"] == "."           # chdir 한 디렉터리 기준 상대 경로
    assert Path(out["cwd"]).resolve() == Path(os.getcwd()).resolve()   # -chdir 를 써도 path.cwd 는 원래 cwd
    assert Path(out["cwd"]).resolve() != workdir.resolve()


def test_workdir_is_a_copy_outside_the_repo(workdir):
    assert (workdir / "main.tf").exists()
    assert (workdir / ".terraform.lock.hcl").exists()
    assert not str(workdir).startswith(str(Path(__file__).resolve().parent.parent))
