from requests.exceptions import RequestException
from datapatch import LookupException
from followthemoney.dataset import Version

from zavod import settings
from zavod.logs import get_logger
from zavod.meta import Dataset
from zavod.context import Context, ContextStats
from zavod.exc import RunFailedException, UnacceptedReviewsError
from zavod.archive import STATEMENTS_RAW, dataset_artifact_path, dataset_data_path
from zavod.runtime.lake import build_statements_parquet, dump_statements_pack
from zavod.runtime.loader import load_entry_point
from zavod.runtime.manifest import Manifest
from zavod.runner.enrich import enrich
from zavod.reset import reset_caches

# HACK: Importing the enrich module in the test avoids a segfault otherwise happening
# on OS X, probably related to the nested use of import_module.
assert enrich is not None

log = get_logger(__name__)


def crawl_dataset(dataset: Dataset, version: Version) -> ContextStats:
    """Load the dataset entry point, configure a context, and then execute the entry
    point; finally disband the context."""
    if dataset.model.disabled:
        log.info(f"Source is disabled: {dataset.name}")
        return ContextStats()

    Manifest.create(dataset, version)
    context = Context(dataset, version)
    try:
        context.begin()
        context.log.info(
            "Running dataset",
            data_path=dataset_data_path(dataset.name),
            data_time=settings.RUN_TIME_ISO,
            version=context.version.id,
        )
        entry_point = load_entry_point(dataset)
        entry_point(context)
        context.flush()
        context.finalize_statements()
        build_statements_parquet(dataset, context.version)
        dump_statements_pack(dataset, context.version)
        # The raw statements file has served its purpose; only the derived
        # parquet and pack artifacts remain (and get published).
        dataset_artifact_path(dataset.name, context.version, STATEMENTS_RAW).unlink()
        context.log.info(
            "Run completed",
            version=context.version.id,
            entities=context.stats.entities,
            statements=context.stats.statements,
        )
        if settings.DEBUG:
            context.debug_lookups()
        return context.stats
    except (SystemExit, KeyboardInterrupt) as kint:
        context.log.warning("Interrupted")
        raise RunFailedException() from kint
    except LookupException as lexc:
        context.log.error(lexc.message, lookup=lexc.lookup.name, value=lexc.value)
        raise RunFailedException() from lexc
    except RequestException as rexc:
        url = rexc.request.url if rexc.request else None
        if rexc.response is not None:
            context.log.exception(
                f"Runner failed with {type(rexc).__name__} on {url}",
                error_str=str(rexc),
                url=url,
                response_code=rexc.response.status_code,
                response_text=rexc.response.text,
            )
        else:
            context.log.exception(
                f"Runner failed with {type(rexc).__name__}",
                error_str=str(rexc),
                url=url,
            )
        raise RunFailedException() from rexc
    except UnacceptedReviewsError as uexc:
        # A human clears the backlog in the review UI, so the issues agent
        # can't fix this failure with a code change.
        context.log.exception(f"Runner failed: {str(uexc)}", agent="skip")
        raise RunFailedException() from uexc
    except Exception as exc:
        context.log.exception(f"Runner failed: {str(exc)}")
        raise RunFailedException() from exc
    finally:
        context.close()
        reset_caches()
