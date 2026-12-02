import pytest

from benchmarks.conftest import Journal

pytestmark = pytest.mark.asyncio


@pytest.mark.parametrize("num_models", [250, 500, 1000])
async def test_loading_rows_with_unloaded_many_to_many(
    aio_benchmark, num_models: int, journals_in_db: list[Journal]
):
    @aio_benchmark
    async def load_all():
        return await Journal.objects.filter(level=10).all()

    journals = load_all()
    assert len(journals) == num_models
    assert journals[0].related == []
