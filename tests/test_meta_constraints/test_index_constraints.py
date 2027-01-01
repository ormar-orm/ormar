import pytest
import sqlalchemy

import ormar.fields.constraints
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Product(ormar.Model):
    ormar_config = base_ormar_config.copy(
        tablename="products",
        constraints=[
            ormar.fields.constraints.IndexColumns("company", "name", name="my_index"),
            ormar.fields.constraints.IndexColumns("location", "company_type"),
        ],
    )

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)
    company: str = ormar.String(max_length=200)
    location: str = ormar.String(max_length=200)
    company_type: str = ormar.String(max_length=200)


class Badge(ormar.Model):
    ormar_config = base_ormar_config.copy(
        tablename="badges",
        constraints=[ormar.fields.constraints.IndexColumns("code", unique=True)],
    )

    id: int = ormar.Integer(primary_key=True)
    code: str = ormar.String(max_length=100)


class StaffBadge(Badge):
    ormar_config = base_ormar_config.copy(tablename="staff_badges")


class Label(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="labels")

    id: int = ormar.Integer(primary_key=True)


class LabelLink(ormar.Model):
    ormar_config = base_ormar_config.copy(
        tablename="label_links",
        constraints=[
            ormar.fields.constraints.IndexColumns("note", unique=True),
        ],
    )

    id: int = ormar.Integer(primary_key=True)
    note: str = ormar.String(max_length=100)


class Labelled(ormar.Model):
    ormar_config = base_ormar_config.copy(abstract=True)

    id: int = ormar.Integer(primary_key=True)
    labels = ormar.ManyToMany(Label, through=LabelLink, related_name="labelled")


class Box(Labelled):
    ormar_config = base_ormar_config.copy(tablename="boxes")


class Jar(Labelled):
    ormar_config = base_ormar_config.copy(tablename="jars")


class SortedLink(ormar.Model):
    ormar_config = base_ormar_config.copy(
        tablename="sorted_links",
        constraints=[
            ormar.fields.constraints.UniqueColumns("note", name="uq_sorted_note"),
            ormar.fields.constraints.CheckColumns(
                "position > 0 AND position < 100000 AND (note = 'a' OR position > 2)",
                name="ck_sorted_position",
            ),
        ],
    )

    id: int = ormar.Integer(primary_key=True)
    note: str = ormar.String(max_length=100)
    position: int = ormar.Integer(default=1)


class SortedLabelled(ormar.Model):
    ormar_config = base_ormar_config.copy(abstract=True)

    id: int = ormar.Integer(primary_key=True)
    labels = ormar.ManyToMany(Label, through=SortedLink, related_name="sorted")


class Crate(SortedLabelled):
    ormar_config = base_ormar_config.copy(tablename="crates")


create_test_database = init_tests(base_ormar_config)


def test_table_structure():
    assert len(Product.ormar_config.table.indexes) > 0
    indexes = sorted(
        list(Product.ormar_config.table.indexes), key=lambda x: x.name, reverse=True
    )
    test_index = indexes[0]
    assert test_index.name == "my_index"
    assert [col.name for col in test_index.columns] == ["company", "name"]

    test_index = indexes[1]
    assert test_index.name == "ix_products_location_company_type"
    assert [col.name for col in test_index.columns] == ["location", "company_type"]


@pytest.mark.asyncio
async def test_index_is_not_unique():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await Product.objects.create(
                name="Cookies", company="Nestle", location="A", company_type="B"
            )
            await Product.objects.create(
                name="Mars", company="Mars", location="B", company_type="Z"
            )
            await Product.objects.create(
                name="Mars", company="Nestle", location="C", company_type="X"
            )
            await Product.objects.create(
                name="Mars", company="Mars", location="D", company_type="Y"
            )


@pytest.mark.asyncio
async def test_unique_index_inherited_from_concrete_model_is_unique():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await Badge.objects.create(code="a")
            await StaffBadge.objects.create(code="a")
            with pytest.raises(sqlalchemy.exc.IntegrityError):
                await StaffBadge.objects.create(code="a")


def link_table(model):
    return model.ormar_config.model_fields["labels"].through.ormar_config.table


@pytest.mark.parametrize("model", [Box, Jar])
def test_inherited_through_model_has_its_own_index(model):
    table = link_table(model=model)
    assert table.name == f"label_links_{model.ormar_config.tablename}"
    assert [(index.name, index.unique) for index in table.indexes] == [
        (f"ix_{table.name}_note", True)
    ]


@pytest.mark.asyncio
async def test_inherited_through_model_keeps_named_constraints_in_the_database():
    def reflected(connection):
        inspector = sqlalchemy.inspect(connection)
        name = link_table(model=Crate).name
        return {
            constraint["name"]
            for constraint in [
                *inspector.get_unique_constraints(name),
                *inspector.get_check_constraints(name),
            ]
        }

    async with base_ormar_config.engine.connect() as connection:
        names = await connection.run_sync(reflected)
    assert names == {"uq_sorted_note", "ck_sorted_position"}
