from unittest.mock import patch

import pytest
from urllib3 import HTTPResponse

from zavod import settings
from zavod.meta.http import HTTP
from zavod.runtime.http_ import make_session


@pytest.mark.parametrize(
    "retry_after, expected",
    [
        pytest.param(5, 5, id="short-wait-respected"),
        pytest.param(3600, settings.HTTP_RETRY_BACKOFF_MAX, id="long-wait-capped"),
    ],
)
def test_retry_after_wait_is_bounded(retry_after: int, expected: int) -> None:
    session = make_session(HTTP({}))
    retries = session.get_adapter("https://example.com").max_retries
    response = HTTPResponse(status=503, headers={"Retry-After": str(retry_after)})
    with patch("time.sleep") as sleep:
        retries.sleep(response)
    sleep.assert_called_once_with(expected)
