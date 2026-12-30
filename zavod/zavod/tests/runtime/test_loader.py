import pytest
from pathlib import Path
from types import FunctionType

from zavod.meta import Dataset
from zavod.runtime.loader import load_entry_point, example_function


def test_load_entry_point(testdataset1: Dataset):
    func = load_entry_point(testdataset1)
    assert func is not None
    assert isinstance(func, FunctionType)


def test_load_entry_point_relative_import(testdataset1: Dataset, tmp_path: Path):
    tmp_path.joinpath("helper.py").write_text("VALUE = 42\n")
    tmp_path.joinpath("crawler.py").write_text(
        "from .helper import VALUE\n\ndef crawl(context):\n    return VALUE\n"
    )
    testdataset1.base_path = tmp_path
    testdataset1.model.entry_point = "crawler.py"
    func = load_entry_point(testdataset1)
    assert func(None) == 42


def test_load_module_by_name(testdataset1: Dataset, analyzer: Dataset):
    testdataset1.model.entry_point = "zavod.runtime.loader:example_function"
    func = load_entry_point(testdataset1)
    assert func is not None
    assert func == example_function

    with pytest.raises(RuntimeError):
        testdataset1.model.entry_point = "zavod.runtime.loader:does_not_exist"
        load_entry_point(testdataset1)

    with pytest.raises(RuntimeError):
        testdataset1.model.entry_point = None
        load_entry_point(testdataset1)
