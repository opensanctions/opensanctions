import re
from datetime import datetime
from html import unescape
from typing import Any, Literal
from urllib.parse import urljoin
from zoneinfo import ZoneInfo

from pydantic import BaseModel, Field
from zavod import Context, helpers as h
from zavod.extract.llm import DEFAULT_MODEL, run_typed_text_prompt
from zavod.stateful.review import (
    TextSourceValue,
    assert_all_accepted,
    review_extraction,
)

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
    "Melle",
]

# The AMF anonymises some respondents as single-letter placeholders: "M. X",
# "Société A", "MM. A, B et C". A placeholder letter must not run on into the
# rest of a real name, such as "M Capital Partners", "X-Trade" or "B*CAPITAL".
PLACEHOLDER = r"[A-Z](?![\w*-]|\s+[A-Z][a-zà-ÿ])"
COMMA_PREFIX_ANON = "(,|et) +(" + "|".join(PREFIXES) + r")[\. \b]+" + PLACEHOLDER
PREFIX_ANON = "(" + "|".join(PREFIXES) + r")[\. \b]+" + PLACEHOLDER
COMMA_ANON = r"(,|et) +" + PLACEHOLDER

ENTITY_SCHEMA_DESCRIPTION = (
    "Person for individuals, usually introduced by M., Mme, MM., Monsieur or "
    "Madame. LegalEntity for companies, banks, funds and other organisations."
)
NAME_DESCRIPTION = (
    "The name as written in the text, without a leading 'La société', 'Société' "
    "or 'M.'/'Mme' prefix unless the prefix is part of the name, as in "
    "'Société Générale'."
)
PREVIOUS_NAMES_DESCRIPTION = (
    "Former names of the same entity, introduced by 'anciennement' or "
    "'anciennement dénommée'."
)
ABBREVIATIONS_DESCRIPTION = (
    "Acronyms or short forms of the same entity given in brackets after its name, "
    "e.g. 'SGAM' in 'SOCIETE GENERALE ASSET MANAGEMENT (SGAM)'. Never list them "
    "as separate respondents."
)
SUCCESSIONS_DESCRIPTION = (
    "Pairs where one listed entity takes over the rights of another, introduced "
    "by 'venant aux droits de' or 'aux droits de laquelle vient'. Both names "
    "must also be listed as respondents."
)


class Respondent(BaseModel):
    entity_schema: Literal["Person", "LegalEntity"] = Field(
        description=ENTITY_SCHEMA_DESCRIPTION
    )
    name: str = Field(description=NAME_DESCRIPTION)
    previous_names: list[str] = Field(
        default=[], description=PREVIOUS_NAMES_DESCRIPTION
    )
    abbreviations: list[str] = Field(default=[], description=ABBREVIATIONS_DESCRIPTION)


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
            "Each person or entity concerned by the decision. Leave out anonymised "
            "placeholders such as 'M. X' or 'la société Y'."
        )
    )
    successions: list[Succession] = Field(
        default=[], description=SUCCESSIONS_DESCRIPTION
    )


PROMPT = f"""
Extract the respondents named in the attached text. The text lists the persons and
organisations concerned by a decision of the Sanctions Commission of the French
Autorité des marchés financiers (AMF). It is in French and may separate respondents
with line breaks (<br />), commas or "et".

The AMF anonymises some respondents with single capital letters, e.g. "M. X",
"Société A", "MM. A, B et C" or "Sociétés X, Y et Z". NEVER include these
placeholders. A single letter that is part of a real name, e.g.
"M Capital Partners" or "X-Trade Brokers", is not a placeholder.

If the text names no real respondent, return an empty list of respondents.

ONLY include names that appear in the text. NEVER infer, translate, correct or
generate names.

Specific fields:

`entity_schema`: {ENTITY_SCHEMA_DESCRIPTION}

`name`: {NAME_DESCRIPTION}

`previous_names`: {PREVIOUS_NAMES_DESCRIPTION}

`abbreviations`: {ABBREVIATIONS_DESCRIPTION}

`successions`: {SUCCESSIONS_DESCRIPTION}
"""


def has_real_name(raw: str) -> bool:
    """Whether anything but placeholders, prefixes and punctuation is left.

    Skipping placeholder-only text saves an LLM call and a review that could
    only ever extract no respondents."""
    residue = re.sub(COMMA_PREFIX_ANON, "", raw)
    residue = re.sub(PREFIX_ANON, "", residue)
    residue = re.sub(COMMA_ANON, "", residue)
    residue = re.sub(r"<br\s*/?>", " ", residue)
    return re.search(r"\w{2,}", residue) is not None


def respondent_id(context: Context, name: str) -> str:
    id_ = context.make_id(name)
    assert id_ is not None
    return id_


def parse_listing_date(timestamp: str) -> str:
    # The AMF publishes from Paris; UTC would shift late-evening entries a day back.
    published = datetime.fromtimestamp(int(timestamp), ZoneInfo("Europe/Paris"))
    return published.date().isoformat()


def extract_respondents(context: Context, raw: str) -> tuple[Respondents, str] | None:
    """Return the accepted respondents named in the text and their origin, or None
    while the extraction awaits review."""
    source_value = TextSourceValue(
        key_parts=raw, label="Respondents (text_egard)", text=raw
    )
    prompt_result = run_typed_text_prompt(
        context, PROMPT, source_value.value_string, response_type=Respondents
    )
    # An accepted review of the same text, e.g. from the lookup backfill, is
    # kept even when the prompt result differs from its original extraction.
    review = review_extraction(
        context,
        source_value=source_value,
        original_extraction=prompt_result,
        origin=DEFAULT_MODEL,
    )
    if not review.accepted:
        return None
    assert review.origin is not None, review.key
    return review.extracted_data, review.origin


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
        entity.add("name", respondent.name, origin=origin)
        entity.add("previousName", respondent.previous_names, origin=origin)
        entity.add("abbreviation", respondent.abbreviations, origin=origin)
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
    # TODO: remove after the first production run. Reviews renamed these
    # respondents: a leading article dropped, a merged or misspelt Caisse
    # d'Epargne fixed, and a company name restored from the decision.
    for old_name, new_name in [
        ("Financière Henry IV", "Financière Henry IV Société Nouvelle"),
        ("La Société Générale", "Société Générale"),
        (
            "La Société de gestion des fonds d'investissement de Bretagne",
            "Société de gestion des fonds d'investissement de Bretagne",
        ),
        (
            "la Caisse Nationale des Caisses d'Epargne et de Prévoyance",
            "Caisse Nationale des Caisses d'Epargne et de Prévoyance",
        ),
        ("la Caisse d'Epargne d'Aquitaine Nord", "Caisse d'Epargne d'Aquitaine Nord"),
        (
            "la Caisse d'Epargne d'Aquitaine Poitou-Charentes",
            "Caisse d'Epargne d'Aquitaine Poitou-Charentes",
        ),
        ("la Caisse d'Epargne d'Ile de France", "Caisse d'Epargne d'Ile de France"),
        (
            "la Caisse d'Epargne d'Ile de France Nord",
            "Caisse d'Epargne d'Ile de France Nord",
        ),
        (
            "la Caisse d'Epargne d'Ile de France Paris",
            "Caisse d'Epargne d'Ile de France Paris",
        ),
        (
            "la Caisse d'Epargne de Basse Normandie",
            "Caisse d'Epargne de Basse Normandie",
        ),
        ("la Caisse d'Epargne de Cote d'Azur", "Caisse d'Epargne de Cote d'Azur"),
        ("la Caisse d'Epargne de Normandie", "Caisse d'Epargne de Normandie"),
        (
            "la Caisse d'Epargne de Poitou-Charentes",
            "Caisse d'Epargne de Poitou-Charentes",
        ),
        (
            "la Caisse d'Epargne de Provence Alpes Corse",
            "Caisse d'Epargne de Provence Alpes Corse",
        ),
        (
            "la Caisse d'Epargne de Provence Bourgogne Franche-Comté",
            "Caisse d'Epargne de Bourgogne Franche-Comté",
        ),
        ("la Caisse d'Epargne de Rhone-Alpes", "Caisse d'Epargne de Rhone-Alpes"),
        (
            "la Caisses d'Epargne de Rhone-Alpes Lyon",
            "Caisse d'Epargne de Rhone-Alpes Lyon",
        ),
        ("la Caisses d'Epargne des Alpes", "Caisse d'Epargne des Alpes"),
    ]:
        context.rekey(
            respondent_id(context, old_name), respondent_id(context, new_name)
        )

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
        if not has_real_name(raw_names):
            continue

        extracted = extract_respondents(context, raw_names)
        if extracted is None:
            continue
        respondents, origin = extracted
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
            origin=origin,
            reason=reason,
            listing_date=listing_date,
            title=title,
            source_urls=source_urls,
        )

    assert_all_accepted(context, raise_on_unaccepted=False)
