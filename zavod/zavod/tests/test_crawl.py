import logging

import pytest

from zavod import settings
from zavod.context import Context
from zavod.crawl import crawl_dataset
from zavod.exc import RunFailedException, UnacceptedReviewsError
from zavod.meta import Dataset
from zavod.runtime.issues import DatasetIssues


def test_unaccepted_reviews_failure_is_skipped_by_agent(
    testdataset1: Dataset,
    monkeypatch: pytest.MonkeyPatch,
    logger: logging.Logger,
) -> None:
    def entry_point(context: Context) -> None:
        raise UnacceptedReviewsError("There are 2 unaccepted items for dataset x")

    monkeypatch.setattr("zavod.crawl.load_entry_point", lambda dataset: entry_point)

    with pytest.raises(RunFailedException):
        crawl_dataset(testdataset1, settings.RUN_VERSION)

    issues = DatasetIssues(testdataset1, settings.RUN_VERSION)
    errors = [i for i in issues.all() if i["level"] == "error"]
    assert len(errors) == 1
    assert errors[0]["message"].startswith("Runner failed: There are 2 unaccepted")
    assert errors[0]["data"]["agent"] == "skip"
