from base64 import b64encode
from datetime import timedelta

import pytest
import requests_mock
from rigour.time import naive_now

from zavod.archive import dataset_data_path
from zavod.extract.zyte_api import (
    UnblockFailedException,
    ZyteAPIRequest,
    fetch,
    fetch_html,
    fetch_json,
    fetch_resource,
    fetch_text,
)
from zavod.meta.dataset import Dataset
from zavod.tests.util import make_context


def test_browser_html(testdataset1: Dataset):
    context = make_context(testdataset1)

    with requests_mock.Mocker() as m:
        m.post(
            "https://api.zyte.com/v1/extract",
            json={
                "browserHtml": "<html><h1>Hello, World!</h1></html>",
                "statusCode": 200,
            },
        )
        doc = fetch_html(context, "https://test.com/bla", ".//h1")
        el = doc.find(".//h1")
        assert el.text == "Hello, World!"
        assert m.call_count == 1
        request = m.request_history[0]
        request_body = request.json()
        assert "javascript" not in request_body
        assert request_body["browserHtml"] is True, request_body
        assert request_body["url"] == "https://test.com/bla", request_body
        assert request_body["actions"] == [], request_body

        action = {"some": "blob"}
        doc = fetch_html(
            context,
            "https://test.com/bla",
            ".//h1",
            actions=[action],
            javascript=True,
        )
        request2 = m.request_history[1]
        request_body2 = request2.json()
        assert request_body2["actions"] == [action], request_body2
        assert request_body2["javascript"], request_body2

    context.close()


def test_fetch_html_http_response_body(testdataset1: Dataset):
    context = make_context(testdataset1)

    with requests_mock.Mocker() as m:
        m.post(
            "https://api.zyte.com/v1/extract",
            json={
                "httpResponseBody": b64encode(
                    b"<html><h1>Hello, World!</h1></html>"
                ).decode(),
                "httpResponseHeaders": [
                    {"name": "content-type", "value": "text/html; charset=iso-8859-1"}
                ],
                "statusCode": 200,
            },
        )
        doc = fetch_html(
            context, "https://test.com/bla", ".//h1", html_source="httpResponseBody"
        )
        el = doc.find(".//h1")
        assert el.text == "Hello, World!"
        assert m.call_count == 1
        request = m.request_history[0]
        request_body = request.json()
        assert request_body["httpResponseBody"] is True, request_body
        assert request_body["httpResponseHeaders"] is True, request_body
        assert "javascript" not in request_body
        assert request_body["url"] == "https://test.com/bla", request_body
        assert request_body["actions"] == [], request_body

    context.close()


def test_fetch_html_detects_missing_charset(testdataset1: Dataset):
    context = make_context(testdataset1)

    # Legacy pages declare their encoding only in a <meta> tag, not the HTTP
    # Content-Type header. Byte 0xf0 ('š' in windows-1257) is invalid UTF-8, so
    # assuming UTF-8 would crash; the encoding must be detected from the bytes.
    name = "Žemaitaitis Čmilytė Šiauliuose gegužės mėnesį Tėvynės sąjunga"
    page = (
        '<html><head><meta http-equiv="Content-Type" '
        'content="text/html; charset=windows-1257"></head>'
        f"<body><h1>{name}</h1></body></html>"
    )
    with requests_mock.Mocker() as m:
        m.post(
            "https://api.zyte.com/v1/extract",
            json={
                "httpResponseBody": b64encode(page.encode("windows-1257")).decode(),
                # No charset in the header, only in the page's <meta> tag.
                "httpResponseHeaders": [{"name": "content-type", "value": "text/html"}],
                "statusCode": 200,
            },
        )
        doc = fetch_html(
            context, "https://test.com/bla", ".//h1", html_source="httpResponseBody"
        )
        assert doc.find(".//h1").text == name

    context.close()


def test_unblock_failed(testdataset1: Dataset):
    context = make_context(testdataset1)

    with requests_mock.Mocker() as m:
        m.post(
            "https://api.zyte.com/v1/extract",
            json={"browserHtml": "<html><h1>Enable JS</h1></html>", "statusCode": 200},
        )
        with pytest.raises(UnblockFailedException):
            fetch_html(context, "https://test.com/bla", ".//div", backoff_factor=0)
        assert m.call_count == 4

    context.close()


def test_unblock_retry_preserves_request_options(testdataset1: Dataset):
    context = make_context(testdataset1)

    # First response fails the unblock validator, second succeeds. The retry
    # must re-request with the same options (geolocation) and post-process the
    # final document the same way (absolute_links).
    with requests_mock.Mocker() as m:
        m.post(
            "https://api.zyte.com/v1/extract",
            [
                {
                    "json": {
                        "browserHtml": "<html><h1>Enable JS</h1></html>",
                        "statusCode": 200,
                    }
                },
                {
                    "json": {
                        "browserHtml": (
                            '<html><div id="content">'
                            '<a href="/company/foo">Foo</a>'
                            "</div></html>"
                        ),
                        "statusCode": 200,
                    }
                },
            ],
        )
        doc = fetch_html(
            context,
            "https://test.com/bla",
            './/div[@id="content"]',
            geolocation="us",
            absolute_links=True,
            backoff_factor=0,
        )
        assert m.call_count == 2
        for request in m.request_history:
            assert request.json()["geolocation"] == "us", request.json()
        assert doc.xpath(".//a/@href") == ["https://test.com/company/foo"]

    context.close()


def test_caching(testdataset1: Dataset):
    context = make_context(testdataset1)

    with requests_mock.Mocker() as m:
        m.post(
            "https://api.zyte.com/v1/extract",
            json={
                "browserHtml": "<html><h1>Hello, World!</h1></html>",
                "statusCode": 200,
            },
        )
        doc = fetch_html(context, "https://test.com/bla", ".//h1", cache_days=14)
        el = doc.find(".//h1")
        assert el.text == "Hello, World!"
        assert m.call_count == 1

        doc = fetch_html(context, "https://test.com/bla", ".//h1", cache_days=14)
        el = doc.find(".//h1")
        assert el.text == "Hello, World!"
        assert m.call_count == 1  # still 1 because cache hit

    context.close()


@pytest.mark.parametrize(
    "since_offset, expected_requests",
    [
        pytest.param(timedelta(hours=-1), 1, id="stored-after-cutoff-is-reused"),
        pytest.param(timedelta(hours=1), 2, id="stored-before-cutoff-is-refetched"),
    ],
)
def test_cache_since_ignores_older_entries(
    testdataset1: Dataset, since_offset: timedelta, expected_requests: int
):
    context = make_context(testdataset1)
    url = "https://test.com/listing"

    with requests_mock.Mocker() as m:
        m.post(
            "https://api.zyte.com/v1/extract",
            json={"browserHtml": "<html><h1>Page</h1></html>", "statusCode": 200},
        )
        fetch_html(context, url, ".//h1", cache_days=1)
        since = naive_now() + since_offset
        fetch_html(context, url, ".//h1", cache_days=1, cache_since=since)
        assert m.call_count == expected_requests

    context.close()


def test_fetch_resource(testdataset1: Dataset):
    context = make_context(testdataset1)
    url = "https://test.com/download.csv"

    with requests_mock.Mocker() as m:
        m.post(
            "https://api.zyte.com/v1/extract",
            json={
                "httpResponseBody": b64encode(b"name,surname\nSally,Sue").decode(),
                "httpResponseHeaders": [
                    {"name": "content-type", "value": "text/csv; charset=latin-1"}
                ],
                "statusCode": 200,
            },
        )

        # When file is fetched, content-type header is available
        cached, media_type, charset, path = fetch_resource(context, "source.csv", url)
        assert not cached
        assert media_type == "text/csv"
        assert charset == "latin-1"
        with open(path) as f:
            assert f.read() == "name,surname\nSally,Sue"
        assert m.call_count == 1
        request = m.request_history[0]
        request_body = request.json()
        assert request_body["httpResponseBody"] is True, request_body
        assert request_body["httpResponseHeaders"] is True, request_body
        assert request_body["url"] == "https://test.com/download.csv", request_body

        # File already exists, not refetched.
        cached, media_type, charset, path = fetch_resource(context, "source.csv", url)
        assert cached
        assert media_type is None
        assert charset is None
        with open(path) as f:
            assert f.read() == "name,surname\nSally,Sue"
        assert m.call_count == 1

        # It can also assert content type for you
        with pytest.raises(AssertionError) as exc:
            fetch_resource(
                context, "source2.csv", url, expected_media_type="text/plain"
            )
        assert "text/csv" in str(exc.value), exc.value
        with pytest.raises(AssertionError) as exc:
            fetch_resource(context, "source3.csv", url, expected_charset="UTF-8")
        assert "latin-1" in str(exc.value), exc.value
        # A rejected response isn't kept, so the next attempt fetches again rather
        # than being handed back the file that was just turned down.
        data_path = dataset_data_path(context.dataset.name)
        assert not data_path.joinpath("source2.csv").exists()
        assert not data_path.joinpath("source3.csv").exists()
    context.close()


def test_fetch_text(testdataset1: Dataset):
    context = make_context(testdataset1)

    with requests_mock.Mocker() as m:
        m.post(
            "https://api.zyte.com/v1/extract",
            json={
                "httpResponseBody": b64encode(b"Hello, World!").decode(),
                "httpResponseHeaders": [
                    {"name": "content-type", "value": "text/plain; charset=utf-8"}
                ],
                "statusCode": 200,
            },
        )
        cached, media_type, charset, text = fetch_text(
            context,
            "https://test.com/download.txt",
        )
        assert not cached
        assert media_type == "text/plain", media_type
        assert charset == "utf-8", charset
        assert text == "Hello, World!", text
        assert m.call_count == 1
        assert "customHttpRequestHeaders" not in m.request_history[0].json()

    context.close()


def test_fetch_final_url(testdataset1: Dataset):
    context = make_context(testdataset1)

    with requests_mock.Mocker() as m:
        m.post(
            "https://api.zyte.com/v1/extract",
            json={
                "httpResponseBody": b64encode(b"<html></html>").decode(),
                "httpResponseHeaders": [],
                "statusCode": 200,
                "url": "https://test.com/(S(abc))/default.aspx",
            },
        )
        result = fetch(context, ZyteAPIRequest(url="https://test.com/default.aspx"))
        assert result.url == "https://test.com/(S(abc))/default.aspx", result.url

    context.close()


def test_fetch_text_headers(testdataset1: Dataset):
    context = make_context(testdataset1)
    url = "https://test.com/page"

    with requests_mock.Mocker() as m:
        m.post(
            "https://api.zyte.com/v1/extract",
            json={
                "httpResponseBody": b64encode(b'0:{"page": 1}').decode(),
                "httpResponseHeaders": [
                    {"name": "content-type", "value": "text/x-component"}
                ],
                "statusCode": 200,
            },
        )
        cached, media_type, _, text = fetch_text(
            context, url, headers={"RSC": "1"}, cache_days=1
        )
        assert not cached
        assert media_type == "text/x-component", media_type
        assert text == '0:{"page": 1}', text
        request_body = m.request_history[0].json()
        assert request_body["customHttpRequestHeaders"] == [
            {"name": "RSC", "value": "1"}
        ], request_body

        # The headers are part of the cache key: the same URL without them is
        # a different response and must not be served from the cache.
        cached, _, _, _ = fetch_text(context, url, headers={"RSC": "1"}, cache_days=1)
        assert cached
        cached, _, _, _ = fetch_text(context, url, cache_days=1)
        assert not cached
        assert m.call_count == 2

    context.close()


def test_fetch_session(testdataset1: Dataset):
    context = make_context(testdataset1)
    url = "https://test.com/listing"

    with requests_mock.Mocker() as m:
        m.post(
            "https://api.zyte.com/v1/extract",
            json={
                "httpResponseBody": b64encode(b"<p>1</p>").decode(),
                "statusCode": 200,
            },
        )
        first = fetch(context, ZyteAPIRequest(url=url, session_id="abc"))
        assert m.request_history[0].json()["session"] == {"id": "abc"}

        # A session ID differs per run, so it must not change the cache key.
        second = fetch(context, ZyteAPIRequest(url=url, session_id="xyz"))
        assert first.cache_fingerprint == second.cache_fingerprint

        fetch(context, ZyteAPIRequest(url=url))
        assert "session" not in m.request_history[2].json()

    context.close()


def test_fetch_json(testdataset1: Dataset):
    context = make_context(testdataset1)

    with requests_mock.Mocker() as m:
        m.post(
            "https://api.zyte.com/v1/extract",
            json={
                "httpResponseBody": b64encode(b'{"name": "Sally"}').decode(),
                "httpResponseHeaders": [
                    {"name": "content-type", "value": "application/json; charset=utf-8"}
                ],
                "statusCode": 200,
            },
        )
        data = fetch_json(
            context,
            "https://test.com/data.json",
        )
        assert data == {"name": "Sally"}
        assert m.call_count == 1

        request = m.request_history[0]
        request_body = request.json()
        req_heads = request_body["customHttpRequestHeaders"]
        expected_req_heads = [{"name": "Accept", "value": "application/json"}]
        assert req_heads == expected_req_heads, request_body

    context.close()


def test_fetch_json_headers(testdataset1: Dataset):
    context = make_context(testdataset1)

    with requests_mock.Mocker() as m:
        m.post(
            "https://api.zyte.com/v1/extract",
            json={
                "httpResponseBody": b64encode(b'{"name": "Sally"}').decode(),
                "httpResponseHeaders": [
                    {"name": "content-type", "value": "application/json"}
                ],
                "statusCode": 200,
            },
        )
        fetch_json(
            context,
            "https://test.com/data.json",
            headers={"Accept-Language": "he"},
        )
        request_body = m.request_history[0].json()
        assert request_body["customHttpRequestHeaders"] == [
            {"name": "Accept", "value": "application/json"},
            {"name": "Accept-Language", "value": "he"},
        ]

        # Given headers override the default Accept header.
        fetch_json(
            context,
            "https://test.com/data.json",
            headers={"Accept": "application/vnd.api+json"},
        )
        request_body = m.request_history[1].json()
        assert request_body["customHttpRequestHeaders"] == [
            {"name": "Accept", "value": "application/vnd.api+json"},
        ]

    context.close()


def test_fetch_json_expect_json(testdataset1: Dataset):
    context = make_context(testdataset1)

    with requests_mock.Mocker() as m:
        m.post(
            "https://api.zyte.com/v1/extract",
            json={
                "httpResponseBody": b64encode(b"Go away").decode(),
                "httpResponseHeaders": [
                    {"name": "content-type", "value": "text/html; charset=utf-8"}
                ],
                "statusCode": 200,
            },
        )
        with pytest.raises(AssertionError) as exc:
            fetch_json(
                context,
                "https://test.com/data.json",
            )
        assert "text/html" in str(exc.value), exc.value
