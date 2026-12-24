import re
import sys
from collections import defaultdict
from itertools import combinations
from pathlib import Path

from nomenklatura.db import make_session
from nomenklatura.matching.compat import clean_name_ascii
from nomenklatura.stream import StreamEntity
from rigour.text.distance import levenshtein_similarity

from zavod.cli import _load_datasets
from zavod.integration import get_resolver
from zavod.meta import Dataset
from zavod.store import clear_store, get_view

STOPWORDS = re.compile(
    r"[\W](of|and|&|for|in|the|a|an|at|on|by|with|from)[\W$]", re.UNICODE
)


def norm_name(name: str) -> str | None:
    # name = name.lower()
    cleaned = clean_name_ascii(name)
    if cleaned is None:
        return None
    while True:
        cleaned_sub = STOPWORDS.sub(" ", cleaned)
        if cleaned_sub == cleaned:
            break
        cleaned = cleaned_sub
    return cleaned


def crossref_positions(dataset: Dataset) -> None:
    clear_store(dataset)
    view = get_view(dataset, external=True)
    with make_session() as session:
        resolver = get_resolver(session)
        resolver.prune()
        countries: dict[str, dict[str, set[StreamEntity]]] = defaultdict(
            lambda: defaultdict(set)
        )

        for entity in view.entities():
            if not entity.schema.name == "Position":
                continue

            for country in entity.get("country"):
                for name in entity.get("name"):
                    name = norm_name(name)
                    if name is None:
                        continue
                    for token in name.split(" "):
                        countries[country][token].add(entity)
                    # countries[country][name].add(entity)

        for country_posn in countries.values():
            for positions in country_posn.values():
                if len(positions) == 1:
                    continue
                for left, right in combinations(positions, 2):
                    score = levenshtein_similarity(left.caption, right.caption)
                    resolver.suggest(
                        left.id, right.id, score=score, user="position-dedupe"
                    )


if __name__ == "__main__":
    dataset = _load_datasets([Path(p) for p in sys.argv[1:]])
    crossref_positions(dataset)
