import json
from base64 import b64decode, b64encode
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from email.message import Message
from enum import Enum
from pathlib import Path
from time import sleep
from typing import Any, cast

from lxml import etree, html
from normality import predict_encoding
from requests import Session
from requests.adapters import HTTPAdapter
from urllib3 import Retry

from zavod import settings
from zavod.archive import dataset_data_path
from zavod.context import Context
from zavod.runtime.http_ import request_hash

ZYTE_API_URL = "https://api.zyte.com/v1/extract"


class UnblockFailedException(RuntimeError):
    def __init__(self, url: str, validator: str):
        super().__init__(
            f"Unblocking failed for URL: '{url}' with validator: '{validator}'"
        )


def get_content_type(headers: list[dict[str, str]]) -> tuple[str | None, str | None]:
    context_type_headers = [
        h["value"] for h in headers if h["name"].lower() == "content-type"
    ]
    if not context_type_headers:
        return None, None
    header = context_type_headers[0]

    # I kid you not, this is the https://peps.python.org/pep-0594/#cgi recommended
    # way to replace cgi.parse_header
    message = Message()
    message["Content-Type"] = header
    charset = message.get_param("charset")
    charset = charset.lower() if isinstance(charset, str) else None
    media_type = message.get_content_type().lower()

    assert charset is None or isinstance(charset, str), header
    return media_type, charset


def configure_session(session: Session) -> None:
    zyte_retries = Retry(
        total=10,
        backoff_factor=3,
        status_forcelist=list(Retry.RETRY_AFTER_STATUS_CODES) + [500, 520],
        allowed_methods=["POST"],
    )
    session.mount(ZYTE_API_URL, HTTPAdapter(max_retries=zyte_retries))


def fetch_resource(
    context: Context,
    filename: str,
    url: str,
    expected_media_type: str | None = None,
    expected_charset: str | None = None,
    geolocation: str | None = None,
    method: str | None = None,
    body: bytes | None = None,
    headers: dict[str, str] | None = None,
) -> tuple[bool, str | None, str | None, Path]:
    """
    Fetch a resource using Zyte API and save to filesystem.

    The content type and charset can be used to assert expected
    types (and successful unblocking by Zyte) and for appropriate
    text decoding when the encoding can vary. Do so via the expected_
    arguments unless more logic is required.

    Args:
        context: The context object.
        filename: The name to use when saving the file.
        url: The URL of the resource.
        expected_media_type: If set, assert that the media type in the
            response content-type header matches this value. Not enforced
            when the file already exists locally.
        expected_charset: If set, assert that the charset in the response
            content-type header matches this value. Not enforced
            when the file already exists locally.

    Returns:
        A tuple of:
            - A boolean indicating whether the file was cached.
            - The media type of the response, None if cached.
            - The charset of the response, None if cached.
            - The path to the saved file.
    """
    data_path = dataset_data_path(context.dataset.name)
    out_path = data_path.joinpath(filename)
    if out_path.exists():
        return True, None, None, out_path

    if settings.ZYTE_API_KEY is None:
        raise RuntimeError("OPENSANCTIONS_ZYTE_API_KEY is not set")

    context.log.info("Fetching file", url=url)
    # This repeats a lot of what's in fetch(), but fetch() focuses on decoding either
    # a text response or a base64-encoded response to text, whereas here we want to
    # save the raw bytes to a file. Letting fetch cover both cases seems more complex than
    # just constructing the right request here.
    zyte_data: dict[str, Any] = {
        "httpResponseBody": True,
        "httpResponseHeaders": True,
    }
    if method is not None:
        zyte_data["httpRequestMethod"] = method
    if body is not None:
        zyte_data["httpRequestBody"] = b64encode(body).decode("utf-8")
    if headers is not None:
        zyte_data["customHttpRequestHeaders"] = [
            {"name": k, "value": v} for k, v in headers.items()
        ]
    if geolocation is not None:
        zyte_data["geolocation"] = geolocation
    context.log.debug(f"Zyte API request: {url}", data=zyte_data)
    zyte_data["url"] = url
    out_path.parent.mkdir(parents=True, exist_ok=True)
    configure_session(context.http)

    timeout = context.dataset.http.zyte_timeout
    api_response = context.http.post(
        ZYTE_API_URL,
        auth=(settings.ZYTE_API_KEY, ""),
        json=zyte_data,
        timeout=(timeout, timeout),
    )
    api_response.raise_for_status()

    file_base64 = api_response.json()["httpResponseBody"]
    media_type, charset = get_content_type(api_response.json()["httpResponseHeaders"])

    if expected_media_type:
        assert media_type == expected_media_type, (media_type, charset, url)
    if expected_charset:
        assert charset == expected_charset, (media_type, charset, url)

    with open(out_path, "wb") as fh:
        fh.write(b64decode(file_base64))

    return False, media_type, charset, out_path


class ZyteScrapeType(Enum):
    BROWSER_HTML = "browserHtml"
    HTTP_RESPONSE_BODY = "httpResponseBody"


@dataclass
class ZyteAPIRequest:
    """Container dataclass for possible arguments to the Zyte API."""

    url: str
    method: str | None = None  # Defaults to GET server-side
    body: bytes | None = None

    scrape_type: ZyteScrapeType = ZyteScrapeType.HTTP_RESPONSE_BODY
    actions: list[dict[str, Any]] | None = None
    headers: dict[str, str] | None = None
    geolocation: str | None = None
    # Forces JavaScript execution on a browser request to be enabled
    javascript: bool | None = None
    # Cookies sent with the request, e.g. [{"name": "x", "value": "y", "domain": ".example.com"}]
    request_cookies: list[dict[str, Any]] | None = None
    # Request that response cookies be included in the ZyteResult
    response_cookies: bool = False
    # Requests sharing a session ID go out from the same IP with the cookies
    # accumulated across the session, e.g. to page through an ASP.NET listing
    # whose postbacks are checked against the session. Not part of the cache key.
    session_id: str | None = None


@dataclass
class ZyteResult:
    """Container dataclass for a response from the Zyte API."""

    response_text: str

    # If the response is served from the cache, status_code is None
    status_code: int | None

    # The cache fingerprint
    cache_fingerprint: str
    from_cache: bool

    # As returned in the Content-Type header
    media_type: str | None = None
    charset: str | None = None
    # Cookies returned by the server, populated when response_cookies=True
    cookies: list[dict[str, Any]] | None = None
    # The final URL after redirects, e.g. to read a session ID a server puts in
    # the path. None when the response is served from the cache.
    url: str | None = None

    def invalidate_cache(self, context: Context) -> None:
        context.cache.delete(self.cache_fingerprint)


def get_cache_fingerprint(request_data: dict[str, Any]) -> str:
    # Slight abuse of the cache key to produce keys of the usual style.
    # Technically this isn't the data that's sent
    # to the target server (url), but technically we're not caching the response
    # from Zyte API either, we're caching its HTML contents.
    request_data = request_data.copy()
    url = request_data.pop("url")
    return request_hash(url, data=request_data)


def fetch(
    context: Context,
    zyte_request: ZyteAPIRequest,
    cache_days: int | None = None,
    cache_since: datetime | None = None,
) -> ZyteResult:
    """
    Fetch using the Zyte API.

    Note that this function uses the cache, but does not set the cache. This should be done by
    callers after verifying that the content is valid and worthy of being cached.

    Args:
        context: The context object.
        zyte_request: The request to send
        cache_days: The allowed age of a cache hit.
        cache_since: Ignore cache entries stored before this time (UTC if naive).
            Only applies if `cache_days` is set.
    Returns:
        A ZyteResult
    """

    if settings.ZYTE_API_KEY is None:
        raise RuntimeError("OPENSANCTIONS_ZYTE_API_KEY is not set")

    zyte_data: dict[str, Any] = {
        "url": zyte_request.url,
        "httpResponseHeaders": True,
    }
    if zyte_request.method is not None:
        zyte_data["httpRequestMethod"] = zyte_request.method
    if zyte_request.body is not None:
        zyte_data["httpRequestBody"] = b64encode(zyte_request.body).decode("utf-8")

    if zyte_request.headers is not None:
        zyte_data["customHttpRequestHeaders"] = [
            {"name": k, "value": v} for k, v in zyte_request.headers.items()
        ]
    if zyte_request.geolocation is not None:
        zyte_data["geolocation"] = zyte_request.geolocation
    if zyte_request.actions is not None:
        zyte_data["actions"] = zyte_request.actions
    if zyte_request.javascript is not None:
        zyte_data["javascript"] = zyte_request.javascript
    if zyte_request.request_cookies is not None:
        zyte_data["requestCookies"] = zyte_request.request_cookies
    if zyte_request.response_cookies:
        zyte_data["responseCookies"] = True
    zyte_data[zyte_request.scrape_type.value] = True

    fingerprint = get_cache_fingerprint(zyte_data)

    if cache_days is not None:
        text = context.cache.get(
            fingerprint, max_age=cache_days, min_timestamp=cache_since
        )
        if text is not None:
            context.log.debug(
                "HTTP cache hit", url=zyte_request.url, fingerprint=fingerprint
            )
            return ZyteResult(
                response_text=text,
                status_code=None,
                from_cache=True,
                cache_fingerprint=fingerprint,
            )

    if zyte_request.session_id is not None:
        zyte_data["session"] = {"id": zyte_request.session_id}

    context.log.debug(f"Zyte API request: {zyte_request.url}", data=zyte_data)
    configure_session(context.http)

    timeout = context.dataset.http.zyte_timeout
    api_response = context.http.post(
        ZYTE_API_URL,
        auth=(settings.ZYTE_API_KEY, ""),
        json=zyte_data,
        timeout=(timeout, timeout),
    )
    api_response.raise_for_status()

    text = api_response.json()[zyte_request.scrape_type.value]
    assert text is not None
    media_type, charset = get_content_type(
        api_response.json().get("httpResponseHeaders", [])
    )
    if zyte_request.scrape_type == ZyteScrapeType.HTTP_RESPONSE_BODY:
        b64_text = b64decode(text)
        # The Content-Type header often omits the charset, leaving the encoding
        # declared only in an HTML <meta> tag (e.g. legacy windows-1257 pages).
        # Assuming UTF-8 then raises on the first non-ASCII byte, so detect the
        # encoding from the bytes when the header doesn't state it.
        encoding = charset if charset is not None else predict_encoding(b64_text)
        text = b64_text.decode(encoding)

    cookies = (
        api_response.json().get("responseCookies")
        if zyte_request.response_cookies
        else None
    )
    return ZyteResult(
        status_code=api_response.json()["statusCode"],
        response_text=text,
        media_type=media_type,
        charset=charset,
        from_cache=False,
        cache_fingerprint=fingerprint,
        cookies=cookies,
        url=api_response.json().get("url"),
    )


def fetch_text(
    context: Context,
    url: str,
    geolocation: str | None = None,
    cache_days: int | None = None,
    expected_media_type: str | None = None,
    expected_charset: str | None = None,
    headers: dict[str, str] | None = None,
) -> tuple[bool, str | None, str | None, str]:
    """
    Fetch a text document using the Zyte API.

    The content type and charset can be used to assert expected
    types (and successful unblocking by Zyte) and for appropriate
    text decoding when the encoding can vary. Do so via the expected_
    arguments unless more logic is required.

    Args:
        context: The context object.
        url: The URL of the text document.
        geolocation: The country code to route the request through.
        cache_days: The allowed age of a cache hit. If set, the response is
            also written to the cache.
        expected_media_type: If set, assert that the media type in the
            response content-type header matches this value.
        expected_charset: If set, assert that the charset in the response
            content-type header matches this value.
        headers: HTTP headers to send to the target server, by name. They
            are part of the cache key.

    Returns:
        A tuple of:
            - A boolean indicating whether the text was cached.
            - The media type of the response, None if cached.
            - The charset of the response, None if cached.
            - The text content.
    """
    zyte_result = fetch(
        context,
        ZyteAPIRequest(
            scrape_type=ZyteScrapeType.HTTP_RESPONSE_BODY,
            url=url,
            headers=headers,
            geolocation=geolocation,
        ),
        cache_days=cache_days,
    )
    if expected_media_type and zyte_result.media_type:
        assert zyte_result.media_type == expected_media_type, (
            zyte_result.media_type,
            zyte_result.charset,
            url,
        )
    if expected_charset and zyte_result.charset:
        assert zyte_result.charset == expected_charset, (
            zyte_result.media_type,
            zyte_result.charset,
            url,
        )

    if not zyte_result.from_cache and cache_days is not None:
        context.cache.set(zyte_result.cache_fingerprint, zyte_result.response_text)

    return (
        zyte_result.from_cache,
        zyte_result.media_type,
        zyte_result.charset,
        zyte_result.response_text,
    )


def fetch_json(
    context: Context,
    url: str,
    cache_days: int | None = None,
    expected_media_type: str | None = "application/json",
    geolocation: str | None = None,
    headers: dict[str, str] | None = None,
) -> Any:
    """
    Fetch a JSON document using the Zyte API.

    Args:
        context: The context object.
        url: The URL of the JSON document.
        cache_days: The allowed age of a cache hit. If set, the response is
            also written to the cache.
        expected_media_type: If set, assert that the media type in the
            response content-type header matches this value.
        geolocation: The country code to route the request through.
        headers: HTTP headers to send to the target server, by name, in
            addition to `Accept: application/json`, which they can override.
            They are part of the cache key.

    Returns:
        A JSON document.
    """

    zyte_result = fetch(
        context,
        ZyteAPIRequest(
            scrape_type=ZyteScrapeType.HTTP_RESPONSE_BODY,
            url=url,
            headers={"Accept": "application/json", **(headers or {})},
            geolocation=geolocation,
        ),
        cache_days=cache_days,
    )
    if (
        expected_media_type
        and zyte_result.media_type
        and zyte_result.media_type != expected_media_type
    ):
        msg = f"Expected media type {expected_media_type} but got {zyte_result.media_type} for {url}"
        context.log.error(
            msg,
            expected_media_type=expected_media_type,
            media_type=zyte_result.media_type,
            charset=zyte_result.charset,
            response_text=zyte_result.response_text,
        )
        raise AssertionError(msg)

    try:
        doc = json.loads(zyte_result.response_text)
    except json.JSONDecodeError:
        # A truncated cache entry would otherwise raise on every run until it expires.
        zyte_result.invalidate_cache(context)
        raise

    if not zyte_result.from_cache and cache_days is not None:
        context.cache.set(zyte_result.cache_fingerprint, zyte_result.response_text)
    return doc


def fetch_html(
    context: Context,
    url: str,
    unblock_validator: str,
    actions: Sequence[dict[str, Any]] = (),
    html_source: str = "browserHtml",
    javascript: bool | None = None,
    geolocation: str | None = None,
    request_cookies: list[dict[str, Any]] | None = None,
    cache_days: int | None = None,
    retries: int = 3,
    backoff_factor: int = 3,
    previous_retries: int = 0,
    absolute_links: bool = False,
    cache_since: datetime | None = None,
) -> etree._Element:
    """
    Fetch a web page using the Zyte API.

    Args:
        unblock_validator: XPath matching at least one element if and only if
            unblocking was successful. This is important to ensure we don't cache
            pages that weren't actually unblocked successfully.
        html_source: browserHtml | httpResponseBody
        retries: The number of times to retry if unblocking fails.
        backoff_factor: Factor to scale the pause between retries.
        absolute_links: Whether to convert relative links to absolute links.
            Doesn't take redirects into account.
        cache_since: Ignore cache entries stored before this time (UTC if naive).
            Use it with `cache_days` when pages must not be combined with older
            ones, like the pages of a listing.

    Returns:
        The parsed HTML document serialized from the DOM.
    """
    zyte_result = fetch(
        context,
        ZyteAPIRequest(
            scrape_type=ZyteScrapeType(html_source),
            url=url,
            geolocation=geolocation,
            actions=list(actions),
            javascript=javascript,
            request_cookies=request_cookies,
        ),
        cache_days=cache_days,
        cache_since=cache_since,
    )

    doc: etree._Element | None = None
    try:
        doc = html.fromstring(zyte_result.response_text)
    except etree.ParserError as exc:
        context.log.debug("Response is not parseable HTML", url=url, error=str(exc))

    # A response that doesn't parse at all — typically an empty body — is as
    # unusable as one that wasn't unblocked, so both take the same path.
    matches = doc.xpath(unblock_validator) if doc is not None else None
    if doc is None or not isinstance(matches, list) or not len(matches) > 0:
        # If we've cached a response that no longer passes validation (likely because the code changed),
        # invalidate it so that we don't just get the same cached response on retry.
        zyte_result.invalidate_cache(context)

        if previous_retries < retries:
            pause = backoff_factor * (2 ** (previous_retries + 1))
            context.log.debug(
                f"Unblocking failed, sleeping {pause}s then retrying",
                url=url,
                retries=retries,
                previous_retries=previous_retries,
            )
            sleep(pause)
            return fetch_html(
                context,
                url,
                unblock_validator,
                actions,
                html_source=html_source,
                javascript=javascript,
                geolocation=geolocation,
                request_cookies=request_cookies,
                cache_days=cache_days,
                retries=retries,
                backoff_factor=backoff_factor,
                previous_retries=previous_retries + 1,
                absolute_links=absolute_links,
                cache_since=cache_since,
            )
        context.log.debug("Unblocking failed", url=url, html=zyte_result.response_text)
        raise UnblockFailedException(url, unblock_validator)

    if absolute_links and isinstance(doc, html.HtmlElement):
        cast(html.HtmlElement, doc).make_links_absolute(url)

    if not zyte_result.from_cache and cache_days is not None:
        context.cache.set(zyte_result.cache_fingerprint, zyte_result.response_text)
    return doc
