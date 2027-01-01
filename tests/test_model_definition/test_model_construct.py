from typing import Optional

import pytest

import ormar
from tests.lifespan import init_tests
from tests.model_zoo import (
    Album,
    Course,
    Enrollment,
    Label,
    Order,
    OrderLine,
    Post,
    Sticker,
    Student,
    Track,
)
from tests.relation_invariants import RelationReport, check_relations
from tests.settings import create_config

base_ormar_config = create_config()


class NickNames(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="nicks")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100, nullable=False, name="hq_name")


class NicksHq(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="nicks_x_hq")


class HQ(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="hqs")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100, nullable=False, name="hq_name")
    nicks: list[NickNames] = ormar.ManyToMany(NickNames, through=NicksHq)


class Company(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="companies")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100, nullable=False, name="company_name")
    founded: Optional[int] = ormar.Integer(nullable=True)
    hq: Optional[HQ] = ormar.ForeignKey(HQ)


create_test_database = init_tests(base_ormar_config)


@pytest.mark.asyncio
async def test_construct_with_empty_relation():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await HQ.objects.create(name="Main")
            comp = Company(name="Banzai", hq=None, founded=1988)
            comp2 = Company.model_construct(
                **dict(name="Banzai", hq=None, founded=1988)
            )
            assert comp.model_dump() == comp2.model_dump()


@pytest.mark.asyncio
async def test_init_and_construct_has_same_effect():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            hq = await HQ.objects.create(name="Main")
            comp = Company(name="Banzai", hq=hq, founded=1988)
            comp2 = Company.model_construct(**dict(name="Banzai", hq=hq, founded=1988))
            assert comp.model_dump() == comp2.model_dump()

            comp3 = Company.model_construct(
                **dict(name="Banzai", hq=hq.model_dump(), founded=1988)
            )
            assert comp.model_dump() == comp3.model_dump()


@pytest.mark.asyncio
async def test_init_and_construct_has_same_effect_with_m2m():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            n1 = await NickNames(name="test").save()
            n2 = await NickNames(name="test2").save()
            hq = HQ(name="Main", nicks=[n1, n2])
            hq2 = HQ.model_construct(**dict(name="Main", nicks=[n1, n2]))
            assert hq.model_dump() == hq2.model_dump()

            hq3 = HQ.model_construct(
                **dict(name="Main", nicks=[n1.model_dump(), n2.model_dump()])
            )
            assert hq.model_dump() == hq3.model_dump()


@pytest.mark.parametrize(
    "model_cls, values",
    [
        pytest.param(Track, {"id": 1, "album": {"id": 2}}, id="fk_key_dict"),
        pytest.param(Track, {"id": 1, "album": 2}, id="fk_key"),
        pytest.param(Album, {"id": 1, "tracks": [{"id": 2}]}, id="reverse_key_dict"),
        pytest.param(Post, {"id": 1, "tags": [{"id": 2}, 3]}, id="m2m_key_dicts"),
        pytest.param(Sticker, {"id": 1, "label": {"code": "a"}}, id="to_field_dict"),
        pytest.param(
            Label,
            {"id": 1, "code": "a", "stickers": [{"id": 2}]},
            id="to_field_reverse",
        ),
        pytest.param(
            OrderLine,
            {"id": 1, "order": {"tenant_id": 1, "number": 7}},
            id="composite_key_dict",
        ),
        pytest.param(
            Order,
            {"tenant_id": 1, "number": 7, "lines": [{"id": 2}]},
            id="composite_reverse",
        ),
        pytest.param(
            Enrollment,
            {"student": {"id": 1}, "course": {"id": 2}},
            id="key_of_foreign_key_dicts",
        ),
        pytest.param(
            Enrollment, {"student": 1, "course": 2}, id="key_of_foreign_key_values"
        ),
        pytest.param(
            Enrollment,
            {"student": Student(id=1), "course": Course(id=2)},
            id="key_of_foreign_key_models",
        ),
    ],
)
def test_construct_with_related_keys_matches_init(model_cls, values):
    built = model_cls(**values)
    constructed = model_cls.model_construct(**values)

    assert constructed.model_dump() == built.model_dump()
    assert check_relations(models=[constructed]) == RelationReport()
