import pytest

from zavod.tests.util import make_context
from zavod.meta import Dataset
from zavod.helpers.securities import make_security


@pytest.mark.parametrize(
    "raw, isin, country",
    [
        ("XS1234567896", "XS1234567896", None),
        ("DE0005140008", "DE0005140008", "de"),
        (" us0378331005 ", "US0378331005", "us"),
    ],
)
def test_make_security_keys_on_normalized_isin(
    testdataset1: Dataset, raw: str, isin: str, country: str | None
):
    context = make_context(testdataset1)
    entity = make_security(context, raw)
    assert entity is not None
    assert entity.id == f"isin-{isin}"
    assert entity.schema.name == "Security"
    assert entity.get("isin") == [isin]
    assert entity.first("country") == country
    context.close()


@pytest.mark.parametrize("raw", ["N/A", "US0378331006"])
def test_make_security_rejects_invalid_isin(testdataset1: Dataset, raw: str):
    context = make_context(testdataset1)
    assert make_security(context, raw) is None
    context.close()
