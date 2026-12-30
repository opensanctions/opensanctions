from typing import Any

from banal import ensure_list
from followthemoney.settings import USER_AGENT
from urllib3.util import Retry

from zavod import settings
from zavod.logs import get_logger

log = get_logger(__name__)

DEFAULT_RETRY_STATUS_CODES = [500, 502, 504] + list(Retry.RETRY_AFTER_STATUS_CODES)


class HTTP:
    def __init__(self, data: dict[str, Any]) -> None:
        self.total_retries: int = data.get("total_retries", settings.HTTP_RETRY_TOTAL)
        self.backoff_factor: float = data.get(
            "backoff_factor", settings.HTTP_RETRY_BACKOFF_FACTOR
        )
        statuses: set[int] = set(
            data.get("retry_statuses", DEFAULT_RETRY_STATUS_CODES)
            + data.get("additional_retry_statuses", [])
        )
        if "additional_retry_statuses" in data and "retry_statuses" in data:
            log.warning(
                "Both 'retry_statuses' and 'additional_retry_statuses' are set."
            )

        # Minimum time in seconds between the start of one request and the next.
        self.min_interval: float = data.get("min_interval", 0.0)

        # Connect and read timeout in seconds for the context HTTP session.
        self.timeout: int = data.get("timeout", settings.HTTP_TIMEOUT)
        # Zyte API requests get their own, longer budget: the timeout covers a
        # full proxied fetch on Zyte's side, not just one request to the source.
        self.zyte_timeout: int = data.get("zyte_timeout", settings.ZYTE_TIMEOUT)
        self.backoff_max: int = settings.HTTP_RETRY_BACKOFF_MAX
        self.retry_statuses: list[int] = list(statuses)
        retry_methods: list[str] = ensure_list(
            data.get("retry_methods", list(Retry.DEFAULT_ALLOWED_METHODS))
        )
        self.retry_methods: list[str] = retry_methods
        self.user_agent: str = data.get("user_agent") or USER_AGENT
