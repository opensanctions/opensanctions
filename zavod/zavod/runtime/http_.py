import time
import warnings
from collections.abc import Iterable, Mapping
from functools import partial
from pathlib import Path
from typing import Any

from banal import hash_data
from requests import PreparedRequest, Response, Session
from requests.adapters import HTTPAdapter
from urllib3.exceptions import InsecureRequestWarning
from urllib3.util import Retry

from zavod import settings
from zavod.logs import get_logger
from zavod.meta.http import HTTP

log = get_logger(__name__)
warnings.filterwarnings("ignore", category=InsecureRequestWarning)

_Auth = tuple[str, str] | None
_Headers = Mapping[str, str] | None
# Copied from requests-stubs because it's impossible to import from stubs
_Body = (
    Iterable[bytes]
    | str
    | bytes
    # | SupportsRead[str | bytes]
    | list[tuple[Any, Any]]
    | tuple[tuple[Any, Any], ...]
    | Mapping[Any, Any]
)


class PacedHTTPAdapter(HTTPAdapter):
    """Space out requests so that they start at least `min_interval` seconds apart.

    Automatic retries happen within a single `send`, and wait for the retry backoff.
    """

    def __init__(self, min_interval: float, max_retries: Retry) -> None:
        super().__init__(max_retries=max_retries)
        self.min_interval = min_interval
        self._last_start: float | None = None

    def send(self, request: PreparedRequest, *args: Any, **kwargs: Any) -> Response:
        if self._last_start is not None:
            delay = self._last_start + self.min_interval - time.monotonic()
            if delay > 0:
                log.debug("Pacing HTTP request", url=request.url, delay=round(delay, 2))
                time.sleep(delay)
        self._last_start = time.monotonic()
        return super().send(request, *args, **kwargs)


def make_session(http_conf: HTTP) -> Session:
    session = Session()
    session.headers["User-Agent"] = http_conf.user_agent
    # Too many of our target sites have invalid SSL certificates:
    session.verify = False
    # Default timeout only for callers that use the session directly. All the
    # convenience methods (Context.fetch_*) and the Zyte extractor pass an
    # explicit timeout, so this is just a safety net against an unbounded hang.
    session.request = partial(  # type: ignore
        session.request,
        timeout=http_conf.timeout,
    )
    retries = Retry(
        total=http_conf.total_retries,
        backoff_factor=http_conf.backoff_factor,
        backoff_max=http_conf.backoff_max,
        # A server can ask for hours via Retry-After, and the crawler would sleep
        # through them with its database transaction open.
        retry_after_max=http_conf.backoff_max,
        status_forcelist=http_conf.retry_statuses,
        allowed_methods=http_conf.retry_methods,
    )
    # A single adapter, so that the interval applies across both schemes.
    adapter = PacedHTTPAdapter(http_conf.min_interval, max_retries=retries)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


def request_hash(
    url: str,
    auth: _Auth | None = None,
    method: str = "GET",
    data: Any = None,
    encoding: str | None = None,
    headers: _Headers = None,
) -> str:
    """
    Generate a unique fingerprint for an HTTP request.
    Args:
        url: The URL of the request.
        auth: The authentication credentials.
        method: The HTTP method of the request.
        data: The data to be sent in the request body.
        encoding: The character encoding used to decode the response body.
        headers: Representation-varying headers to include in the fingerprint.
    Returns:
        A unique fingerprint for the request (url + hashed payload).
    """
    parts: tuple[Any, ...] = (auth, method, data)
    if encoding is not None:
        parts = (*parts, encoding)
    if headers is not None:
        normalized_headers = tuple(
            sorted((key.lower(), value.strip()) for key, value in headers.items())
        )
        parts = (*parts, normalized_headers)
    hsh = hash_data(parts)
    return f"{url}[{hsh}]"


def fetch_file(
    session: Session,
    url: str,
    name: str,
    data_path: Path = settings.DATA_PATH,
    auth: Any | None = None,
    headers: Any | None = None,
    method: str = "GET",
    data: _Body | None = None,
) -> Path:
    """Fetch a (large) file via HTTP to the data path."""
    out_path = data_path.joinpath(name)
    if out_path.exists():
        return out_path
    log.info("Fetching file", url=url)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with session.request(
        method=method,
        url=url,
        auth=auth,
        headers=headers,
        stream=True,
        data=data,
    ) as res:
        res.raise_for_status()
        with open(out_path, "wb") as fh:
            fh.writelines(res.iter_content(chunk_size=8192 * 10))
    return out_path
