"""Read run state from the data.opensanctions.org archive.

Archive semantics this module encodes:

* `artifacts/{name}/versions.json` holds `{"items": [...], "last_successful"}`;
  `items[-1]` is the most recent run, successful or not.
* The item window is bounded, but every run archives its own `versions.json`
  snapshot, so older history is reachable by hopping snapshots — see
  `iter_versions`.
* Version IDs are `YYYYMMDDHHMMSS-xxx` — parseable run timestamps.
* Failed runs still archive `index.json`, `issues.json` and `issues.log`, but
  `statistics.json`, `statements.pack`, `resources.json` and `delta.json` are
  only present for successful runs.
"""

import json
from collections.abc import Generator
from dataclasses import dataclass
from datetime import UTC, datetime
from functools import lru_cache
from itertools import islice
from typing import TYPE_CHECKING, Any

from . import session

if TYPE_CHECKING:
    from google.cloud.storage import Bucket  # type: ignore

ARCHIVE_SITE = "https://data.opensanctions.org"
# The GCS bucket the site serves: same object paths, but readable with
# credentials rather than publicly. See enable_gcs.
ARCHIVE_BUCKET = "data.opensanctions.org"
# The scopes we maintain are published as separate catalogs with disjoint
# dataset sets: default (sanctions/PEPs) and KYB (corporate registries).
CATALOG_URLS = [
    f"{ARCHIVE_SITE}/datasets/latest/default/catalog.json",
    f"{ARCHIVE_SITE}/datasets/latest/kyb/catalog.json",
]

# Reading more than this many issues from one run is pointless for agent
# selection and reporting alike — a dataset in that state needs different
# handling. get_issues reads one extra record so callers can detect
# truncation via len(issues) > MAX_ISSUES.
MAX_ISSUES = 500

# The artifacts a run may leave behind, in the order we report them.
RUN_ARTIFACTS = [
    "index.json",
    "issues.json",
    "issues.log",
    "statistics.json",
    "statements.pack",
    "resources.json",
    "delta.json",
]
# The subset archived even when the run failed; the rest of RUN_ARTIFACTS is
# only ever exported by successful runs.
FAILED_RUN_ARTIFACTS = ["index.json", "issues.json", "issues.log"]


def artifact_url(dataset_name: str, version_id: str, resource: str) -> str:
    return f"{ARCHIVE_SITE}/artifacts/{dataset_name}/{version_id}/{resource}"


def version_timestamp(version_id: str) -> datetime | None:
    """Parse the run timestamp encoded in a version ID like `20260709103756-gpp`."""
    try:
        stamp = version_id.split("-", 1)[0]
        return datetime.strptime(stamp, "%Y%m%d%H%M%S").replace(tzinfo=UTC)
    except ValueError:
        return None


@dataclass
class VersionsInfo:
    """The run history of a dataset, as read from versions.json."""

    items: list[str]
    last_successful: str | None

    @property
    def latest(self) -> str | None:
        return self.items[-1] if self.items else None

    @property
    def latest_failed(self) -> bool:
        return self.latest is not None and self.latest != self.last_successful

    def runs_since_success(self) -> list[str]:
        """Version IDs of the consecutive failed runs after the last success.

        When the last success is older than the (capped, 100-entry) history
        page, every listed run is failed and the true count is even higher.
        """
        if self.last_successful in self.items:
            return self.items[self.items.index(self.last_successful) + 1 :]
        return list(self.items)


_bucket: "Bucket | None" = None


def enable_gcs() -> None:
    """Read JSON artifacts straight from the GCS bucket instead of over HTTPS.

    The public site refuses some objects that do exist — old runs of datasets
    that have since been removed answer 403, not 404 — which makes deep history
    unreadable over HTTPS. Reading the bucket needs `google-cloud-storage`
    (a zavod dependency, so already in the workspace venv) and credentials,
    which the standalone contexts this package targets don't have; hence opt-in,
    and hence the lazy import.

    Call before the first fetch: fetch_json memoizes per URL, not per backend.
    """
    global _bucket
    from google.cloud.storage import Client

    _bucket = Client().bucket(ARCHIVE_BUCKET)


def _fetch_gcs_json(url: str) -> Any | None:
    """Read one archive URL's object from the bucket; None when it doesn't exist."""
    from google.cloud.exceptions import NotFound

    assert _bucket is not None
    blob = _bucket.blob(url.removeprefix(f"{ARCHIVE_SITE}/"))
    try:
        return json.loads(blob.download_as_bytes())
    except NotFound:
        return None


@lru_cache(maxsize=1024)
def fetch_json(url: str) -> Any | None:
    """GET and parse a JSON document, memoized per URL for the process lifetime.

    The issues agent and the diagnose report both read a dataset's
    versions.json and issues.json; memoizing spares the duplicate round-trips
    and guarantees both describe the same run even if a new one publishes
    mid-process. Version-prefixed artifact URLs are immutable, so entries
    never go stale; versions.json can, but minutes-level staleness within one
    process is deliberate. Treat results as read-only — every caller gets the
    same object.

    Returns None on 404 (cached: absent stays absent). Other HTTP errors and
    unparseable payloads raise, and are not cached, so a retry gets a fresh
    attempt.
    """
    if _bucket is not None:
        return _fetch_gcs_json(url)
    response = session.get(url)
    if response.status_code == 404:
        return None
    response.raise_for_status()
    return response.json()


def get_versions(dataset_name: str) -> VersionsInfo | None:
    """Fetch a dataset's run history; None if it was never deployed."""
    data = fetch_json(f"{ARCHIVE_SITE}/artifacts/{dataset_name}/versions.json")
    if data is None:
        return None
    return VersionsInfo(
        items=list(data.get("items", [])),
        last_successful=data.get("last_successful"),
    )


def iter_versions(
    dataset_name: str, start: str | None = None
) -> Generator[str, None, None]:
    """Yield a dataset's version IDs newest first, walking the whole history.

    The root versions.json only lists a bounded window of recent runs. Each run
    archives a snapshot of that window as it stood at the time, so the walk
    continues at the snapshot of the oldest version seen so far and stops once
    a window adds nothing new (genesis reached, or the snapshot is missing).

    `start` resumes the walk at an archived version instead of the newest run,
    reading that version's own snapshot — so consecutive walks can page through
    a long history. Yields nothing if the dataset or the start version has no
    versions.json.
    """
    url = f"{ARCHIVE_SITE}/artifacts/{dataset_name}/versions.json"
    if start is not None:
        url = artifact_url(dataset_name, start, "versions.json")
    seen: set[str] = set()
    while True:
        data = fetch_json(url)
        if data is None:
            return
        items = list(data.get("items", []))
        fresh = [item for item in reversed(items) if item not in seen]
        if not fresh:
            return
        yield from fresh
        seen.update(fresh)
        url = artifact_url(dataset_name, items[0], "versions.json")


def head_artifact(
    dataset_name: str, version_id: str, resource: str
) -> tuple[int, int | None]:
    """HEAD-check one artifact; returns (status_code, content_length).

    Asks for identity encoding — with gzip the CDN omits Content-Length.
    """
    response = session.head(
        artifact_url(dataset_name, version_id, resource),
        headers={"Accept-Encoding": "identity"},
    )
    length = response.headers.get("Content-Length")
    return response.status_code, int(length) if length is not None else None


def fetch_artifact(dataset_name: str, version_id: str, resource: str) -> Any | None:
    """Fetch and parse one run's JSON artifact; None when absent (cached)."""
    return fetch_json(artifact_url(dataset_name, version_id, resource))


def iter_issues(
    dataset_name: str, version_id: str
) -> Generator[dict[str, Any], None, None]:
    """Stream one run's issues from its line-based issues.log.

    issues.json holds the same records wrapped in one document, but KYB-scale
    sources log issues by the thousand — streaming the log lets callers cap
    the read or consume it all incrementally. Raises FileNotFoundError when
    the run has no issues.log.
    """
    url = artifact_url(dataset_name, version_id, "issues.log")
    response = session.get(url, stream=True)
    if response.status_code == 404:
        raise FileNotFoundError(url)
    response.raise_for_status()
    try:
        for line in response.iter_lines():
            if line:
                yield json.loads(line)
    finally:
        response.close()


@lru_cache(maxsize=256)
def get_issues(dataset_name: str, version_id: str) -> list[dict[str, Any]] | None:
    """The first MAX_ISSUES + 1 issues of one run; None when the log is missing.

    Check len(issues) > MAX_ISSUES to detect a truncated read. Treat the
    result as read-only; the cache hands every caller the same list.
    """
    try:
        return list(islice(iter_issues(dataset_name, version_id), MAX_ISSUES + 1))
    except FileNotFoundError:
        return None


def iter_catalog_datasets() -> Generator[dict[str, Any], None, None]:
    """Yield the dataset entries of every published catalog, deduped by name.

    The catalogs are disjoint today; first catalog wins if that ever changes.
    Not routed through fetch_json: the catalogs are large (~20MB parsed for
    the default scope), read once, and a missing catalog is a hard error
    rather than a None.
    """
    seen: set[str] = set()
    for url in CATALOG_URLS:
        response = session.get(url)
        response.raise_for_status()
        for dataset in response.json().get("datasets", []):
            name = dataset.get("name")
            if name and name not in seen:
                seen.add(name)
                yield dataset
