"""Record a negative dedupe judgement between two entities, so xref and the
review tools stop proposing them as a match.

Usage: python contrib/never_merge.py <entity_id> <other_id>

If the two are already in the same cluster, split them first with
`zavod explode-cluster` and re-merge the correct members with
`zavod merge-cluster`.
"""

import getpass
import logging
import sys

import click
from nomenklatura.db import make_session
from nomenklatura.judgement import Judgement
from zavod.integration import get_resolver
from zavod.logs import configure_logging, get_logger

log = get_logger("never_merge")


@click.command()
@click.argument("entity_id", type=str)
@click.argument("other_id", type=str)
def never_merge(entity_id: str, other_id: str) -> None:
    configure_logging(level=logging.INFO)
    with make_session() as session:
        resolver = get_resolver(session)
        resolver.load_into_memory()
        judgement = resolver.get_judgement(entity_id, other_id)
        if judgement == Judgement.POSITIVE:
            log.error(
                "Entities are in the same cluster; explode it first",
                entity_id=entity_id,
                other_id=other_id,
                canonical_id=resolver.get_canonical(entity_id),
            )
            sys.exit(1)
        if judgement == Judgement.NEGATIVE:
            log.info("Already judged negative", entity_id=entity_id, other_id=other_id)
            return
        resolver.decide(entity_id, other_id, Judgement.NEGATIVE, user=getpass.getuser())
        log.info("Judged negative", entity_id=entity_id, other_id=other_id)


if __name__ == "__main__":
    never_merge()
