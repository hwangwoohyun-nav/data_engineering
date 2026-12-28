"""11장: 블록과 변수. 커스텀 블록 타입 정의와 런 안에서의 사용."""
from typing import ClassVar, Optional

from prefect import flow, task
from prefect.blocks.core import Block
from prefect.blocks.fields import SecretDict
from prefect.blocks.system import Secret
from prefect.variables import Variable
from pydantic import SecretStr


class LearnCube(Block):
    """학습용 정육면체 블록. 한 변 길이로 부피를 계산한다.

    ```python
    from flows_11_blocks_variables import LearnCube
    LearnCube.load("rubiks").get_volume()
    ```
    """
    edge_length: float
    color: str = "white"

    def get_volume(self) -> float:
        return self.edge_length ** 3


class LearnCreds(Block):
    """학습용 자격 증명 블록 (SecretStr/SecretDict 필드 가림)."""
    _block_type_name: ClassVar[str] = "Learn Credentials"
    _block_type_slug: ClassVar[str] = "learn-credentials"

    username: str
    password: SecretStr
    extras: SecretDict = SecretDict({})
    region: Optional[str] = None


class LearnWarehouse(Block):
    """다른 블록을 필드로 품는 블록 (블록 참조)."""
    name: str
    creds: LearnCreds


@task
def read_config(var_name: str, secret_name: str) -> dict:
    return {"var": Variable.get(var_name, default="fallback"), "secret": Secret.load(secret_name).get()}


@flow
def learn_config(var_name: str, secret_name: str) -> dict:
    return read_config(var_name, secret_name)


@flow
async def learn_config_async(var_name: str) -> str:
    return await Variable.get(var_name, default="fallback")
