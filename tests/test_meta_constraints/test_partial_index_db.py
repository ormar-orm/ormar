"""
A partial unique index on PostgreSQL and SQLite: rows outside its condition
may repeat values, and upserts can target it. MySQL has no partial indexes,
so this module is not collected there (see ``tests/conftest.py``).
"""

from typing import Optional

import pytest
import sqlalchemy

import ormar
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class PairingCode(ormar.Model):
    ormar_config = base_ormar_config.copy(
        tablename="partial_codes",
        constraints=[
            ormar.IndexColumns("code_hash", unique=True, where="used_at IS NULL")
        ],
    )

    id: int = ormar.Integer(primary_key=True)
    code_hash: str = ormar.String(max_length=50)
    used_at: Optional[int] = ormar.Integer(nullable=True)
    child: int = ormar.Integer(default=0)


class GiftCode(PairingCode):
    ormar_config = base_ormar_config.copy(tablename="partial_gift_codes")


class Voucher(ormar.Model):
    ormar_config = base_ormar_config.copy(
        tablename="partial_vouchers",
        constraints=[
            ormar.UniqueColumns("code_hash"),
            ormar.IndexColumns("code_hash", unique=True, where="used_at IS NULL"),
        ],
    )

    id: int = ormar.Integer(primary_key=True)
    code_hash: str = ormar.String(max_length=50)
    used_at: Optional[int] = ormar.Integer(nullable=True)
    child: int = ormar.Integer(default=0)


create_test_database = init_tests(base_ormar_config)


@pytest.mark.asyncio
@pytest.mark.parametrize("model", [PairingCode, GiftCode], ids=["own", "inherited"])
async def test_partial_unique_index_skips_rows_outside_its_condition(
    model: type[PairingCode],
) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await model.objects.create(code_hash="a", used_at=1)
            await model.objects.create(code_hash="a", used_at=2)
            await model.objects.create(code_hash="a")
            with pytest.raises(sqlalchemy.exc.IntegrityError):
                await model.objects.create(code_hash="a")


@pytest.mark.asyncio
async def test_create_upsert_targets_partial_unique_index() -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await PairingCode.objects.create(code_hash="a", used_at=1, child=1)
            live = await PairingCode.objects.create(code_hash="a", child=1)
            upserted = await PairingCode.objects.create(
                code_hash="a",
                child=2,
                on_conflict="update",
                conflict_target=["code_hash"],
                update_fields=["child"],
            )
            assert (upserted.id, upserted.child) == (live.id, 2)


@pytest.mark.asyncio
async def test_bulk_create_upsert_targets_partial_unique_index() -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await PairingCode.objects.create(code_hash="a", used_at=1, child=1)
            await PairingCode.objects.create(code_hash="a", child=1)
            await PairingCode.objects.bulk_create(
                [PairingCode(code_hash="a", child=2), PairingCode(code_hash="b")],
                on_conflict="update",
                conflict_target=["code_hash"],
                update_fields=["child"],
            )
            rows = await PairingCode.objects.order_by("id").values_list(
                ["code_hash", "used_at", "child"]
            )
            assert rows == [("a", 1, 1), ("a", None, 2), ("b", None, 0)]


@pytest.mark.asyncio
async def test_upsert_uses_full_unique_key_beside_partial_index() -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            used = await Voucher.objects.create(code_hash="a", used_at=1, child=1)
            upserted = await Voucher.objects.create(
                code_hash="a",
                child=2,
                on_conflict="update",
                conflict_target=["code_hash"],
                update_fields=["child"],
            )
            assert (upserted.id, upserted.child) == (used.id, 2)
