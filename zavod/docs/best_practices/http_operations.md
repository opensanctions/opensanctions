# HTTP Operations

## Making requests

Use `context` methods for HTTP operations, as they handle common tasks such as caching, using request sessions with sensible retry defaults, and checking the response status.

```python
text = context.fetch_text(
    context.data_url, method="POST", headers=headers, data=body, cache_days=cache_days
)
```

## Credentials

Read an API key, token or password issued to OpenSanctions from an environment variable named `OPENSANCTIONS_<NAME>`, and fail the crawl when it is unset. Such a crawler can't run in CI; see [`ci_test`](../metadata.md#continuous-integration).

```python
API_KEY = os.environ.get("OPENSANCTIONS_US_CONGRESS_API_KEY")


def crawl(context: Context) -> None:
    assert API_KEY is not None, "No $OPENSANCTIONS_US_CONGRESS_API_KEY key set."
```

A token the site ships to every visitor's browser, such as an API key embedded in its JavaScript, is not a secret. Put it in the crawler, with a comment saying where it comes from.

## Handling bot blocking

Many sites employ bot blocking strategies. We believe this is primarily to mitigate Denial of Service attacks and manage server load, rather than protecting the content from extraction, since the purpose of the sites we scrape is dissemination of their block lists. As long as we are sensitive to our impact on their service and identifiable in their requests, we believe it is ok to work around their bot blocking strategies.

Blocking might result in error statuses like 403; redirects to error pages; or 200 status responses but with different content from what you've seen in the browser.

### Header-based restrictions

If a request using `zavod` fails but your browser succeeds, try setting a more browser-like user-agent header.
```yaml
http:
  user_agent: Mozilla/5.0 (Macintosh; Intel Mac OS X 10_10_3) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/42.0.2311.90 Safari/537.36 (zavod; opensanctions.org)
```

Set it only when the default is blocked, and drop it once a crawl succeeds without it.

If that doesn't work, try more of the common headers sent by browsers:

```python
HEADERS = {
    "origin": "https://www.interpol.int",
    "referer": "https://www.interpol.int/",
    "sec-fetch-mode": "navigate",
    "sec-fetch-site": "none",
    "sec-fetch-user": "?1",
    "upgrade-insecure-requests": "1",
    "user-agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36 (zavod; opensanctions.org)",
}
context.fetch_...(url, headers=HEADERS)
```

### Network/geo-blocking

If it fails in production but not locally, the site might be blocking the production network IP range. It's common to block hosting provider networks for websites intended for humans only. It's also common to block requests from a country other than the publisher; if it works using a VPN exit point in that country, pass that country to the `geolocation` argument.

In both cases, route the request through the [Zyte API](#the-zyte-api) (`zavod.extract.zyte_api`), which proxies and unblocks requests. The `fetch_*` helpers default to the `httpResponseBody` scrape type, which is faster and cheaper than `browserHtml`. Prefer it unless the page needs JavaScript (see below).

### JavaScript challenges

If it works in the browser but you see different content when fetching using `zavod` or `curl`, there might be a javascript challenge that checks whether a full browser is rendering the page. This usually sets a cookie so the browser doesn't have to complete the challenge on each request. These challenges can also be intermittent.

Use `zyte_api.fetch_html`, whose `html_source` defaults to `"browserHtml"`: it renders the page in a browser, executes the JavaScript, and returns the resulting DOM as parsed HTML. It requires an `unblock_validator` XPath that matches only when unblocking succeeded, so challenge pages aren't cached. If you need to wait for specific content or click to reveal data, use the `actions` argument.

### The Zyte API

The helpers in `zavod.extract.zyte_api` route requests through the [Zyte API](https://www.zyte.com/zyte-api/), which handles proxying, geolocation, and browser rendering. They require the `OPENSANCTIONS_ZYTE_API_KEY` environment variable, which is set in production and in the CI crawl of modified datasets. Most take an optional `geolocation` (e.g. `"US"`) and `cache_days`. For requests that need a POST body, custom headers, cookies, or browser actions, build a `ZyteAPIRequest` and call the lower-level `fetch`.

::: zavod.extract.zyte_api.fetch_text
    options:
      heading_level: 4
::: zavod.extract.zyte_api.fetch_json
    options:
      heading_level: 4
::: zavod.extract.zyte_api.fetch_resource
    options:
      heading_level: 4
::: zavod.extract.zyte_api.fetch_html
    options:
      heading_level: 4
::: zavod.extract.zyte_api.fetch
    options:
      heading_level: 4
::: zavod.extract.zyte_api.ZyteAPIRequest
    options:
      heading_level: 4
