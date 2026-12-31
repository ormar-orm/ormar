"""
A partial unique index on PostgreSQL and SQLite: rows outside its condition
may repeat values, and upserts can target it. MySQL has no partial indexes,
so this module is not collected there (see ``tests/conftest.py``).
"""

from enum import Enum
from typing import Any, Optional

import pytest
import sqlalchemy

import ormar
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Status(Enum):
    live = "live"
    dead = "dead"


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


def make_ticket_model(tablename: str, where: Any) -> type[ormar.Model]:
    class Ticket(ormar.Model):
        ormar_config = base_ormar_config.copy(
            tablename=tablename,
            constraints=[ormar.IndexColumns("code", unique=True, where=where)],
        )

        id: int = ormar.Integer(primary_key=True)
        code: str = ormar.String(max_length=50)
        kind: str = ormar.String(max_length=50, default="live")
        status: Optional[Status] = ormar.Enum(
            enum_class=Status, default=Status.live, enum_name="partial_status"
        )
        score: int = ormar.Integer(default=0)

    return Ticket


TICKETS = {
    "equals": make_ticket_model(
        tablename="partial_equals", where=sqlalchemy.column("kind") == "live"
    ),
    "in": make_ticket_model(
        tablename="partial_in", where=sqlalchemy.column("kind").in_(["live", "new"])
    ),
    "greater": make_ticket_model(
        tablename="partial_greater", where=sqlalchemy.column("score") > -1
    ),
    "enum": make_ticket_model(
        tablename="partial_enum",
        where=sqlalchemy.column(
            "status", sqlalchemy.Enum(Status, name="partial_status")
        )
        == Status.live,
    ),
}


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


@pytest.mark.asyncio
@pytest.mark.parametrize("bulk", [False, True], ids=["create", "bulk-create"])
@pytest.mark.parametrize("native", [True, False], ids=["native", "sqlalchemy"])
@pytest.mark.parametrize("condition", list(TICKETS))
async def test_repeated_upserts_match_a_condition_with_a_value(
    condition: str, native: bool, bulk: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """
    PostgreSQL plans a statement prepared on the connection without its bind
    values after several runs, so a bound condition stops matching the index.
    """
    model = TICKETS[condition]
    runs = 80
    upsert: dict[str, Any] = {
        "on_conflict": "update",
        "conflict_target": ["code"],
        "update_fields": ["score"],
    }
    monkeypatch.setattr(base_ormar_config.database, "_native_execution", native)
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            for score in range(runs):
                if bulk:
                    await model.objects.bulk_create(
                        [model(code="a", score=score), model(code="b", score=score)],
                        **upsert,
                    )
                else:
                    await model.objects.create(code="a", score=score, **upsert)
            rows = await model.objects.order_by("code").values_list(["code", "score"])
    expected = [("a", runs - 1), ("b", runs - 1)] if bulk else [("a", runs - 1)]
    assert rows == expected
