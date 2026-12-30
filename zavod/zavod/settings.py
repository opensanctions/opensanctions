from os import environ as env
from pathlib import Path

import nomenklatura.settings
from banal import as_bool
from followthemoney.dataset import Version
from rigour.env import env_str
from rigour.time import datetime_iso

# Assigned rather than imported under an alias so that it is exported:
# zavod configures nomenklatura here, and callers read it back as settings.nk.
nk = nomenklatura.settings

# Logging configuration
LOG_JSON = as_bool(env_str("ZAVOD_LOG_JSON", "false"))

# Debug mode
DEBUG = as_bool(env_str("ZAVOD_DEBUG", "false"))

# Default paths. Repository-relative defaults assume zavod is installed
# editable from its checkout inside the opensanctions repository.
_REPO_ROOT = Path(__file__).parent.parent.parent
META_RESOURCE_PATH = Path(
    env.get("ZAVOD_META_RESOURCE_PATH") or _REPO_ROOT / "meta"
).resolve()
DATA_PATH_ = env_str("ZAVOD_DATA_PATH", "data")
DATA_PATH = Path(env_str("OPENSANCTIONS_DATA_PATH", DATA_PATH_)).resolve()
DATA_PATH.mkdir(parents=True, exist_ok=True)

# Directory tree containing all dataset YAML specifications (the opensanctions
# repository's datasets/ folder). Used to build the full dataset universe for
# evaluating dataset queries.
DATASETS_PATH = Path(
    env.get("ZAVOD_DATASETS_PATH") or _REPO_ROOT / "datasets"
).resolve()

# Per-run timestamp. Pin a version explicitly via the CLI arguments; the
# process default is a fresh version.
RUN_VERSION = Version.new()
RUN_TIME = RUN_VERSION.dt
_run_time_iso = datetime_iso(RUN_TIME)
assert _run_time_iso is not None
RUN_TIME_ISO = _run_time_iso
RUN_DATE = RUN_VERSION.dt.date().isoformat()

ENRICH_TOPICS = {
    "role.pep",
    "role.rca",
    "sanction",
    "sanction.linked",
    "debarment",
    "asset.frozen",
    "poi",
    "gov.soe",
}

# Public URL version
ARCHIVE_SITE = env_str("ZAVOD_ARCHIVE_SITE", "https://data.opensanctions.org")
WEB_SITE = env_str("ZAVOD_WEB_SITE", "https://www.opensanctions.org")

# Bucket to back-fill missing data artifacts from
ARCHIVE_BACKEND = env.get("ZAVOD_ARCHIVE_BACKEND", "FileSystemBackend")
ARCHIVE_BUCKET = env.get("ZAVOD_ARCHIVE_BUCKET", None)
ARCHIVE_BUCKET = env.get("OPENSANCTIONS_BACKFILL_BUCKET", ARCHIVE_BUCKET)
ARCHIVE_PATH = Path(env.get("ZAVOD_ARCHIVE_PATH", DATA_PATH.joinpath("archive")))

# Select the experimental native store for a run with ZAVOD_STORE_BACKEND=redb.
STORE_BACKEND = env.get("ZAVOD_STORE_BACKEND", "duckdb")

# Memory limits (in MB) for the DuckDB instances of the store and of the delta
# hash lookup. The two are separate instances open at the same time during an
# export, and each would otherwise assume DuckDB's default share (80%) of the
# total memory available to the container, resulting in over-committing and running
# out of memory.
STORE_DUCKDB_MEMORY = env.get("ZAVOD_STORE_DUCKDB_MEMORY")
DELTA_DUCKDB_MEMORY = env.get("ZAVOD_DELTA_DUCKDB_MEMORY")

# HTTP settings
# Connect and read timeout in seconds for the context HTTP session. Can be
# overridden per-dataset via the `http.timeout` metadata option.
HTTP_TIMEOUT = 60
# A Zyte API request wraps a whole proxied fetch — picking an exit node, browser
# rendering, and Zyte's own retries against bans — so a healthy one routinely
# takes minutes, far longer than a direct request to the same page. Timing out
# below Zyte's own budget just burns the work it already did and, because
# configure_session retries the POST, multiplies one slow page into a long stall.
# Overridable per-dataset via the `http.zyte_timeout` metadata option.
ZYTE_TIMEOUT = int(env.get("ZAVOD_ZYTE_TIMEOUT", "300"))
HTTP_RETRY_TOTAL = int(env.get("ZAVOD_HTTP_RETRY_TOTAL", "3"))
HTTP_RETRY_BACKOFF_FACTOR = float(env.get("ZAVOD_HTTP_RETRY_BACKOFF_FACTOR", "1.0"))
# Longest wait in seconds between retries, whether from our own exponential backoff
# or from a Retry-After header sent by the server.
HTTP_RETRY_BACKOFF_MAX = int(env.get("ZAVOD_HTTP_RETRY_BACKOFF_MAX", "120"))

# Database-backed cache settings
nk.DB_URL = f"sqlite:///{DATA_PATH.joinpath('zavod.sqlite3').as_posix()}"
nk.DB_URL = env.get("ZAVOD_DATABASE_URI", nk.DB_URL)
nk.DB_URL = env.get("OPENSANCTIONS_DATABASE_URI", nk.DB_URL)

ZYTE_API_KEY = env.get("OPENSANCTIONS_ZYTE_API_KEY", None)
OPENAI_API_KEY = env.get("OPENAI_API_KEY", None)

# Test code in prod code is generally a Bad Idea.
# This is here to allow for fallbacks to skip some external service usage
# which allows us to run more crawlers in CI without introducing mocking for those runs.
# Test code impacted by this should mock settings.CI to False to verify normal operation.
CI = as_bool(env_str("CI", "false"))
