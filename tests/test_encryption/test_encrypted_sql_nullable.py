from typing import Any

import pytest

import ormar
from tests.settings import create_config

base_ormar_config = create_config()


@pytest.mark.parametrize("nullable, sql_nullable", [(True, False), (False, True)])
def test_encrypted_column_follows_sql_nullable(nullable, sql_nullable):
    class Secret(ormar.Model):
        ormar_config = base_ormar_config.copy(tablename=f"secrets_{nullable}".lower())

        id: int = ormar.Integer(primary_key=True)
        value: Any = ormar.String(
            max_length=100,
            nullable=nullable,
            sql_nullable=sql_nullable,
            encrypt_secret="secret",
            encrypt_backend=ormar.EncryptBackends.FERNET,
        )

    assert Secret.ormar_config.model_fields["value"].nullable is nullable
    assert Secret.ormar_config.table.columns["value"].nullable is sql_nullable
