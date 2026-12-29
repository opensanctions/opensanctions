from io import BytesIO
from unittest.mock import patch

import pytest
from requests import PreparedRequest, Response
from requests.adapters import HTTPAdapter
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


class FakeClock:
    """A clock which only advances by sleeping or by requests taking time."""

    def __init__(self) -> None:
        self.now = 1000.0

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds


@pytest.mark.parametrize(
    "conf, request_time, expected_starts",
    [
        pytest.param({}, 0.5, [0.0, 0.5, 1.0], id="unpaced-by-default"),
        pytest.param({"min_interval": 3}, 0.5, [0.0, 3.0, 6.0], id="paced"),
        pytest.param({"min_interval": 3}, 4.0, [0.0, 4.0, 8.0], id="slow-source"),
    ],
)
def test_min_interval(
    conf: dict[str, float], request_time: float, expected_starts: list[float]
) -> None:
    clock = FakeClock()
    starts: list[float] = []

    def send(
        self: HTTPAdapter, request: PreparedRequest, *args: object, **kwargs: object
    ) -> Response:
        starts.append(clock.now - 1000.0)
        clock.now += request_time
        response = Response()
        response.status_code = 200
        response.url = request.url or ""
        response.raw = HTTPResponse(body=BytesIO(), preload_content=False)
        response.request = request
        return response

    session = make_session(HTTP(conf))
    with (
        patch("zavod.runtime.http_.time", clock),
        patch.object(HTTPAdapter, "send", send),
    ):
        # The interval is shared between schemes and hosts.
        session.get("https://example.com/1")
        session.get("http://example.com/2")
        session.get("https://example.org/3")
    assert starts == expected_starts
