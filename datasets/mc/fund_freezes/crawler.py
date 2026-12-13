import re
from typing import Any

from zavod import Context
from zavod import helpers as h

NUMBERING = [f"{chr(ord('a') + i)})" for i in range(16)]
NUMBERING += ["i)", "ii)", "iii)", "iv)", "v)"]
# Common non-word prefixes
SEMI_NUMBERING_SPLITS = [f"; {s}" for s in NUMBERING]
COMMA_NUMBERING_SPLITS = [f", {s}" for s in NUMBERING]
NEWLINE_NUMBERING_SPLITS = [f"\n{s}" for s in NUMBERING]
NUMBERING_SPLITS = (
    SEMI_NUMBERING_SPLITS + COMMA_NUMBERING_SPLITS + NEWLINE_NUMBERING_SPLITS
)
ALIAS_SPLITS = [
    "Egalement connue sous le nom:",
    "Egalement connue sous les noms:",
    "Autrement connu sous le nom de:",
    "Autrement connue sous le nom de:",
    "Anciennement connue sous les noms:",
    "Nom de scène:",
    "(autre dénomination :",
    "(autres dénominations :",
    "autres dénominations:",
    " ou ",
    ";;",
    ",;",
    ";",
] + NUMBERING_SPLITS


def clean_address(text: str | None) -> list[str]:
    if not text:
        return []
    if text.startswith("a)"):
        text = text.replace("a)", "", 1)
    return h.multi_split(text, NUMBERING_SPLITS + ["\r\n"])


def extract_passport_no(text: str | None) -> list[str] | None:
    if not text:
        return None
    # The field also contains names, countries and separate issuance numbers.
    text = re.sub(r"n° de délivrance:\s*[\w-]+", "", text, flags=re.I)
    pattern = (
        r"\b(?:"
        r"\d{2}/[A-Za-z]+(?:\([A-Za-z]+\))? \d{6}|"  # 12/YaKaNa(n) 006213
        r"(?:[A-Z]{1,2}|\d{2,3})[ -](?:[A-Z]{1,2}|\d{2})[ -][A-Z]?\d{5,}|"  # TR-P 614166
        r"(?:[A-Z]{1,2}[ -])?(?=[A-Z0-9]*\d)[A-Z0-9]{5,}"
        r")\b"
    )
    return re.findall(pattern, text)


def crawl_entity(context: Context, data: dict[str, Any]) -> None:
    entity_id = data.pop("mesureId")
    status = data.pop("state")
    if status == "withdrawal":
        return
    type_ = data.pop("nature")
    schema = context.lookup_value("schemata", type_)
    if schema is None:
        context.log.error(f"Schema not found for ({entity_id}) {type_}")
        return

    entity = context.make(schema)
    entity.id = context.make_id("mc-freezes", entity_id)
    entity.add("topics", "sanction")
    details = data.pop("mesureDetails")
    aliases = details.pop("alias")
    aliasProp = "alias"
    # TODO: #2656
    # Aliases splitting is a good candidate for LLM-backed name splitting helper
    # https://github.com/opensanctions/opensanctions/issues/2656
    for alias in h.multi_split(
        aliases, splitters=sorted(ALIAS_SPLITS, key=len, reverse=True)
    ):
        alias = alias.strip()
        if not alias:
            continue
        if "Pseudonymes peu fiables" in alias or "Pseudonyme peu fiable" in alias:
            # After we see a "Pseudonymes peu fiables :" (non-reliable pseudonyms) we switch to the "weakAlias" property
            aliasProp = "weakAlias"
            continue

        if "/" in alias:
            result = context.lookup("aliases", alias, warn_unmatched=True)
            if not result:
                entity.add(aliasProp, alias)
            else:
                for a in result.aliases:
                    entity.add(aliasProp, a)
        else:
            entity.add(aliasProp, alias.strip())
    address = details.pop("adresse")
    entity.add("address", clean_address(address))
    entity.add("notes", details.pop("autresInfos"))

    sanction = h.make_sanction(context, entity)
    sanction.add("reason", details.pop("motifs"))
    sanction.add(
        "provisions", h.multi_split(details.pop("fondementJuridique"), [";", ","])
    )
    sanction.add("program", details.pop("regimeSanction"))
    exp_date = details.pop("dateExpiration")
    h.apply_date(sanction, "endDate", exp_date)

    if schema == "Person":
        name = data.pop("nom")
        first_name = details.pop("prenom")
        # Entities that don't have a first name usually have their full name in the "Nom" field.
        if not first_name:
            h.apply_name(entity, full=name)
        else:
            h.apply_name(entity, first_name=first_name, last_name=name)
        entity.add("gender", details.pop("sexe"))
        for dob in h.multi_split(details.pop("dateNaissance"), [";"]):
            h.apply_date(entity, "birthDate", dob.strip())
        entity.add("birthPlace", details.pop("lieuNaissance"))
        nationality = details.pop("nationalite")
        entity.add(
            "nationality",
            re.split(r",\s*|/|;", nationality),
            original_value=nationality,
        )
        entity.add("position", details.pop("titre"))
        passport = details.pop("passeport")
        entity.add(
            "passportNumber",
            extract_passport_no(passport),
            original_value=passport,
        )
    else:
        entity.add("name", data.pop("nom"))

    context.emit(sanction)
    context.emit(entity)
    context.audit_data(details, ignore=["autoriteMesure", "dateNaissance"])
    context.audit_data(data)


def crawl(context: Context) -> None:
    data = context.fetch_json(context.data_url)
    for record in data:
        crawl_entity(context, record)
