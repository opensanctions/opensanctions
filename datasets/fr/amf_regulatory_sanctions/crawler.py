import re
from datetime import datetime
from html import unescape
from typing import Any, Literal
from urllib.parse import urljoin
from zoneinfo import ZoneInfo

from datapatch import Result
from normality import squash_spaces
from pydantic import BaseModel, Field
from zavod import Context, helpers as h
from zavod.stateful.review import TextSourceValue, review_extraction

PREFIXES = [
    "Sociétés",
    "Société",
    "société",
    "Banque",
    "la société",
    "La société",
    "Caisse",
    "cabinet",
    "La sociétés",
    "les CABINETS",
    "les sociétés",
    "LA",
    "de gestion",
    "cabinets",
    "SCS",  # Société en commandite simple
    r"M\.?",
    "Mme",
    r"MM\.?",
    "Madame",
    "Monsieur",
    "Monsieur",
    "Melle",
]


# A placeholder letter must not run on into the rest of a real name, such as
# "M Capital Partners", "A Plus Finance", "X-Trade" or "B*CAPITAL".
placeholder = r"[A-Z](?![\w*-]|\s+[A-Z][a-zà-ÿ])"
comma_prefix_anon = "(,|et) +(" + "|".join(PREFIXES) + r")[\. \b]+" + placeholder
prefix_anon = "(" + "|".join(PREFIXES) + r")[\. \b]+" + placeholder
comma_anon = r"(,|et) +" + placeholder


class Respondent(BaseModel):
    entity_schema: Literal["Person", "LegalEntity"] = Field(
        description="Person for a natural person; LegalEntity otherwise, or if unsure."
    )
    name: str = Field(
        description=(
            "Current name, without titles (M., Mme) or legal-form prefixes "
            "(la société)."
        )
    )
    previous_names: list[str] = Field(
        default=[],
        description=(
            "Former names, e.g. after 'anciennement' or in "
            "'(aujourd'hui dénommée ...)'."
        ),
    )


class Succession(BaseModel):
    predecessor: str = Field(
        description=(
            "Name of the respondent whose rights and obligations were taken over, "
            "after 'venant aux droits (et obligations) de'. Must match a "
            "respondent's name."
        )
    )
    successor: str = Field(
        description=(
            "Name of the respondent that took them over. Must match a "
            "respondent's name."
        )
    )


class Respondents(BaseModel):
    respondents: list[Respondent] = Field(
        description=(
            "Each person or entity sanctioned by the decision. Leave out anonymised "
            "placeholders such as 'M. X' or 'la société Y'."
        )
    )
    successions: list[Succession] = Field(
        default=[],
        description="Respondents that took over another respondent's rights.",
    )


def clean_names_str(names_str: str) -> str | None:
    names_str = re.sub(comma_prefix_anon, "", names_str)
    names_str = re.sub(prefix_anon, "", names_str)
    names_str = re.sub(comma_anon, "", names_str)
    names_str = squash_spaces(names_str)
    return names_str


def respondent_id(context: Context, name: str) -> str:
    id_ = context.make_id(name)
    assert id_ is not None
    return id_


def respondents_from_lookup(res: Result) -> Respondents:
    respondents: list[Respondent] = []
    for value in res.entities or []:
        if isinstance(value, list):
            name, *previous_names = value
            respondents.append(
                Respondent(
                    entity_schema="LegalEntity",
                    name=name,
                    previous_names=previous_names,
                )
            )
            continue
        assert isinstance(value, str), value
        respondents.append(Respondent(entity_schema="LegalEntity", name=value))

    successions: list[Succession] = []
    for rel in res.relationships or []:
        assert rel["schema"] == "Succession", rel
        assert rel["from_prop"] == "predecessor", rel
        assert rel["to_prop"] == "successor", rel
        # A list names one entity by its current and previous names.
        predecessor = rel["from"][0] if isinstance(rel["from"], list) else rel["from"]
        successor = rel["to"][0] if isinstance(rel["to"], list) else rel["to"]
        successions.append(Succession(predecessor=predecessor, successor=successor))
    return Respondents(respondents=respondents, successions=successions)


def parse_listing_date(timestamp: str) -> str:
    # The AMF publishes from Paris; UTC would shift late-evening entries a day back.
    published = datetime.fromtimestamp(int(timestamp), ZoneInfo("Europe/Paris"))
    return published.date().isoformat()


def emit_respondents(
    context: Context,
    respondents: Respondents,
    *,
    origin: str,
    reason: str,
    listing_date: str,
    title: str,
    source_urls: list[str],
) -> None:
    for respondent in respondents.respondents:
        entity = context.make(respondent.entity_schema)
        entity.id = respondent_id(context, respondent.name)
        entity.add("name", [respondent.name, *respondent.previous_names], origin=origin)
        entity.add("topics", "reg.action")
        entity.add("sourceUrl", source_urls)

        sanction = h.make_sanction(context, entity, key=title)
        sanction.add("reason", reason)
        sanction.add("authorityId", title)
        sanction.add("listingDate", listing_date)
        sanction.add("sourceUrl", source_urls)
        context.emit(sanction)
        context.emit(entity)

    names = {respondent.name for respondent in respondents.respondents}
    for succession in respondents.successions:
        assert succession.predecessor in names, succession
        assert succession.successor in names, succession
        predecessor_id = respondent_id(context, succession.predecessor)
        successor_id = respondent_id(context, succession.successor)
        relation = context.make("Succession")
        relation.id = context.make_id(predecessor_id, successor_id)
        relation.add("predecessor", predecessor_id)
        relation.add("successor", successor_id)
        context.emit(relation)


def crawl(context: Context) -> None:
    # TODO: remove after the first production run. Fixing the placeholder regex
    # restored the leading letter of the first two names. The others were keyed
    # by the str() of a lookup list of current and previous names, and are now
    # keyed by their current name.
    for old_key, new_key in [
        ("Capital Partners", "M Capital Partners"),
        ("Plus Finance", "A Plus Finance"),
        (str(["NATEXIS BLEICHROEDER", "NATIXIS SECURITIES"]), "NATIXIS SECURITIES"),
        (str(["Novactifs Patrimoine", "Ageo Patrimoine"]), "Novactifs Patrimoine"),
        (str(["Signatures", "ARTECOSA"]), "Signatures"),
        (str(["Santen SAS", "Novagali Pharma SA"]), "Santen SAS"),
        (str(["Héraclès", "1855.com"]), "Héraclès"),
        (
            str(
                [
                    "Caceis Investor Services Bank France",
                    "RBC Investor Services Bank France",
                ]
            ),
            "Caceis Investor Services Bank France",
        ),
        (str(["Altaroc Partners", "Amboise Partners SA"]), "Altaroc Partners"),
    ]:
        context.rekey(context.make_id(old_key), context.make_id(new_key))

    response = context.fetch_json(context.data_url)
    if "data" not in response:
        context.log.info("No data available.")
        return

    context.log.info(f"Fetched {len(response['data'])} results.")

    for data_entry in response["data"]:
        reason = unescape(data_entry.pop("theme"))
        listing_date = parse_listing_date(data_entry.pop("date"))
        infos_dict = data_entry.pop("infos")
        context.audit_data(data_entry)

        raw_names = unescape(infos_dict.pop("text_egard"))
        names_str = clean_names_str(raw_names)
        if not names_str:
            continue

        source_value = TextSourceValue(
            key_parts=raw_names, label="Respondents (text_egard)", text=raw_names
        )
        entities_res = context.lookup("entities", names_str)
        # No mapping yet: leave an empty, unaccepted review for a reviewer to fill.
        if entities_res is None:
            context.log.warning(f"No entity mapping for {names_str!r}")
            review_extraction(
                context,
                source_value=source_value,
                original_extraction=Respondents(respondents=[]),
                origin="crawler",
            )
            continue

        respondents = respondents_from_lookup(entities_res)
        # Backfill the lookup as accepted reviews, so the move to reviewed
        # extraction keeps the names we already publish.
        review_extraction(
            context,
            source_value=source_value,
            original_extraction=respondents,
            origin="lookups",
            default_accepted=True,
        )
        if not respondents.respondents:
            continue

        title = infos_dict.pop("title")
        assert title, infos_dict

        source_urls = []
        link: Any = infos_dict.pop("link", None)
        if link is not None:
            if isinstance(link, str):
                source_urls.append(urljoin(context.data_url, link))
            elif isinstance(link, dict) and "url" in link:
                source_urls.append(link["url"])

        download: Any = infos_dict.pop("download", None)
        if download is not None:
            if download_links := download.get("sanction", {}).get("links", {}):
                download_url = download_links.get("url")
                if download_url and isinstance(download_url, str):
                    source_urls.append(urljoin(context.data_url, download_url))

        context.audit_data(
            infos_dict,
            ignore=[
                "text",  # penalty, how much they had to pay
                "recours",  # literally "appeal", something about whether the decision was/can be appealed?
            ],
        )

        emit_respondents(
            context,
            respondents,
            origin="lookups",
            reason=reason,
            listing_date=listing_date,
            title=title,
            source_urls=source_urls,
        )
