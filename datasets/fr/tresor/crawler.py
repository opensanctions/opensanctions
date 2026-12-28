import json
import re
from typing import Any

import requests
from banal import ensure_list
from datapatch import Lookup
from followthemoney import registry
from prefixdate import parse_parts
from rigour.mime.types import JSON

from zavod import Context, Entity
from zavod import helpers as h

HEADERS = {
    "Accept": "application/json",
    "User-Agent": "custom-agent",
}

# The register's own API. It is offline following a cyberattack on DG Trésor in
# December 2026, so the data is read from the ministry's open data portal instead, which
# DG Trésor links to from its interim site. See `check_register_api`.
# https://github.com/opensanctions/opensanctions/issues/6607
REGISTER_API_URL = "https://gels-avoirs.dgtresor.gouv.fr/ApiPublic/api/v1/publication/derniere-publication-fichier-json"
# Connect and read timeout in seconds.
REGISTER_API_TIMEOUT = 10

# The "<label>: <value>" segments of an identification field are joined by a dash.
# The source is inconsistent about the spacing around it, but always leaves at least
# one space on one side, so hyphenated words inside a value are left alone.
IDENTIFICATION_SEPARATOR = re.compile(r"\s+-\s*|\s*-\s+")

SCHEMATA = {
    "Personne physique": "Person",
    "Personne morale": "Organization",
    "Navire": "Vessel",
}


def apply_identification_lookup(
    context: Context, lookup: Lookup, entity: Entity, full: str
) -> bool:
    """Apply the lookup option matching an identification field. Returns True if a match was found, else False."""
    result = lookup.match(full)

    if result is None:
        return False

    if result.schema is not None:
        entity.add_schema(result.schema)
    if result.note:
        entity.add("notes", full, lang="fra")
    if result.props:
        for prop, value in result.props.items():
            if prop == "kppCode":
                entity.add_cast("Company", prop, value, lang="fra", original_value=full)
            else:
                entity.add(prop, value, lang="fra", original_value=full)
    if result.associates:
        for associate in result.associates:
            other = context.make("LegalEntity")
            other.id = context.make_slug("named", associate)
            other.add("name", associate, lang="fra")
            context.emit(other)

            link = context.make("UnknownLink")
            link.id = context.make_id(entity.id, other.id)
            link.add("subject", entity)
            link.add("object", other)
            context.emit(link)
    if result.wallets:
        for wallet_data in result.wallets:
            currency = wallet_data.get("currency")
            publicKey = wallet_data.get("publicKey")
            if currency and publicKey:
                wallet = context.make("CryptoWallet")
                wallet.id = context.make_slug("wallet", currency, publicKey)
                wallet.add("currency", currency)
                wallet.add("publicKey", publicKey)
                wallet.add("holder", entity.id)
                context.emit(wallet)

    return True


def lookup_identification_prop(context: Context, label: str) -> str | None:
    """Map a label from the identification field to an entity property, if it is known."""
    result = context.lookup("identification_label", label)
    if result is None:
        return None
    prop: str = result.prop
    return prop


def resolve_identification_labels(
    context: Context, comment: str, content: str
) -> list[tuple[str, str]] | None:
    """Resolve a labelled identification field into (property, value) pairs.

    The field carries one or more "<label>: <value>" segments joined by a dash, where
    the `identification_label` lookup maps a label to the property it introduces. Where
    one label covers the whole entry, the source puts the label in either `Commentaire`
    or `Identification` and the value in the other field.

    Returns None unless every part of the field is a segment with a known label, so that
    a field which is only partially understood is left to the warning instead.
    """
    parts = [p.strip(" ./;").removesuffix(":").strip() for p in (comment, content)]
    parts = [p for p in parts if len(p)]
    if not len(parts):
        return None

    if len(parts) == 2 and not any(":" in p for p in parts):
        # One field holds the label and the other the value, in either order.
        pairs: list[tuple[str, str]] = []
        for label, value in ((parts[0], parts[1]), (parts[1], parts[0])):
            prop = lookup_identification_prop(context, label)
            if prop is not None:
                pairs.append((prop, value))
        # Both readings being label-like means we cannot tell label from value.
        return pairs if len(pairs) == 1 else None

    props: list[tuple[str, str]] = []
    for part in parts:
        for segment in IDENTIFICATION_SEPARATOR.split(part):
            segment = segment.strip(" ./;")
            if not len(segment):
                continue
            label, separator, value = segment.partition(":")
            value = value.strip(" ./;")
            if not len(separator) or not len(value):
                return None
            prop = lookup_identification_prop(context, label)
            if prop is None:
                return None
            props.append((prop, value))
    return props if len(props) else None


def apply_identification_labels(
    context: Context, entity: Entity, props: list[tuple[str, str]]
) -> bool:
    """Apply resolved identification properties, or none of them if any value is unusable."""
    values: list[tuple[str, list[str], str]] = []
    for prop, value in props:
        prop_ = entity.schema.get(prop)
        if prop_ is None:
            return False
        if prop_.type == registry.date:
            try:
                dates = h.extract_date(
                    context.dataset, value, fallback_to_original=False
                )
            except ValueError:
                return False
            values.append((prop, dates, value))
        else:
            values.append((prop, [value], value))

    for prop, cleaned, original in values:
        entity.add(prop, cleaned, lang="fra", original_value=original)
    return True


def parse_identification(
    context: Context,
    entity: Entity,
    value: dict[str, str],
) -> None:
    """Parse the identification field and add the appropriate properties to the entity.

    The field is free text following a loose "<label>: <value>" convention. A field
    needing a per-value decision is mapped by an option in the `identification_full`
    lookup, whose leading comment holds the rules for adding one. Anything left is
    split into its labelled segments and mapped by label through the
    `identification_label` lookup. A field neither of them covers raises a warning
    with the string to match on.
    """
    comment = value.pop("Commentaire")
    content = value.pop("Identification")
    full = f"{comment}: {content}".strip("/:;-. ")

    if apply_identification_lookup(
        context, context.get_lookup("identification_full"), entity, full
    ):
        return

    labelled = resolve_identification_labels(context, comment, content)
    if labelled is not None and apply_identification_labels(context, entity, labelled):
        return

    context.log.warning("Cannot parse identification field.", full=full)


def apply_prop(
    context: Context,
    entity: Entity,
    sanction: Entity,
    field: str,
    value: dict[str, Any],
) -> None:
    if field == "ALIAS":
        entity.add("alias", value.pop("Alias"), lang="fra")
    elif field == "SEXE":
        entity.add("gender", value.pop("Sexe"), lang="fra")
    elif field == "PRENOM":
        entity.add("firstName", value.pop("Prenom"), lang="fra")
    elif field == "NATIONALITE":
        entity.add("nationality", value.pop("Pays"), lang="fra")
    elif field == "TITRE":
        entity.add("position", value.pop("Titre"), lang="fra")
    elif field == "SITE_INTERNET":
        entity.add("website", value.pop("SiteInternet"))
    elif field == "TELEPHONE":
        entity.add("phone", value.pop("Telephone"))
    elif field == "COURRIEL":
        entity.add("email", value.pop("Courriel"))
    elif field == "NUMERO_OMI":
        entity.add("imoNumber", value.pop("NumeroOMI"))
    elif field == "DATE_DE_NAISSANCE":
        date = parse_parts(value.pop("Annee"), value.pop("Mois"), value.pop("Jour"))
        entity.add("birthDate", date)
    elif field in ("ADRESSE_PM", "ADRESSE_PP"):
        full_address = value.pop("Adresse")
        country = value.pop("Pays")
        if ";" in full_address:
            res = context.lookup("addresses", full_address, warn_unmatched=True)
            # Sometimes the lookup returns a single string, not a list.
            addresses = ensure_list(res.addresses) if res else [full_address]
            assert isinstance(addresses, list), full_address
        else:
            addresses = [full_address]

        for full_address in addresses:
            address = h.make_address(context, full=full_address, country=country)
            h.copy_address(entity, address)
    elif field == "LIEU_DE_NAISSANCE":
        entity.add("birthPlace", value.pop("Lieu"), lang="fra")
        entity.add("country", value.pop("Pays"), lang="fra")
    elif field == "PASSEPORT":
        entity.add("passportNumber", value.pop("NumeroPasseport"))
    elif field == "IDENTIFICATION":
        parse_identification(context, entity, value)
    elif field == "AUTRE_IDENTITE":
        entity.add("idNumber", value.pop("NumeroCarte"))
    elif field == "REFERENCE_UE":
        # The EU's identifier for the listing, not this registry's: authorityId
        # carries IdRegistre, and eu_fsf publishes the EU reference itself.
        value.pop("ReferenceUe")
    elif field == "REFERENCE_ONU":
        sanction.add("unscId", value.pop("ReferenceOnu"))
    elif field == "FONDEMENT_JURIDIQUE":
        # The legal acts that listed, amended or renewed the designation.
        label = value.pop("FondementJuridiqueLabel")
        sanction.add("program", label, lang="fra")
        program_key = h.lookup_sanction_program_key(context, label)
        sanction.add("programId", program_key, original_value=label)
        entity.add("programId", program_key)
        # TODO: derive target countries?
    elif field == "MOTIFS":
        motifs = value.pop("Motifs")
        sanction.add("reason", motifs, lang="fra")
        entity.add("notes", motifs, lang="fra")
    else:
        context.log.warning(
            f"Unknown field [{field}]: {value}", field=field, value=value
        )


def crawl_entity(context: Context, data: dict[str, Any]) -> None:
    # Hash the record as published, before any of it is popped.
    checksum = h.record_hash(data)
    nature = data.pop("Nature")
    reg_id = data.pop("IdRegistre")

    entity_id = context.make_slug(reg_id)
    schema = SCHEMATA.get(nature)
    schema = context.lookup_value("schema_override", entity_id, schema)
    if schema is None:
        context.log.error(f"Unknown entity type: {nature}", nature=nature)
        return
    entity = context.make(schema)
    entity.id = entity_id
    url = (
        f"https://gels-avoirs.dgtresor.gouv.fr/Gels/RegistreDetail?idRegistre={reg_id}"
    )
    entity.add("sourceUrl", url)
    # Extract all program names from the 'FONDEMENT_JURIDIQUE' sections.
    program_names = []
    for detail in data.get("RegistreDetail", []):
        if detail.get("TypeChamp") == "FONDEMENT_JURIDIQUE":
            for val in detail.get("Valeur", []):
                program_name = val.get("FondementJuridiqueLabel")
                if program_name:
                    program_names.append(program_name)
    # Take the first given name in source order: entity.first() picks an arbitrary one.
    first_names: list[str] = []
    for detail in data.get("RegistreDetail", []):
        if detail.get("TypeChamp") == "PRENOM":
            for val in detail.get("Valeur", []):
                prenom = val.get("Prenom")
                if prenom is not None and len(prenom.strip()) > 0:
                    first_names.append(prenom.strip())
    first_name = first_names[0] if len(first_names) > 0 else None
    if len(program_names) == 0:
        context.log.error("Designation without a legal basis", reg_id=reg_id)
        return
    # One sanction per designation: the legal bases are the acts that listed and
    # then amended it, almost always under a single regime.
    sanction = h.make_sanction(
        context,
        entity,
        program_name=program_names[0],
        source_program_key=program_names[0],
        program_key=h.lookup_sanction_program_key(context, program_names[0]),
    )
    sanction.add("authorityId", reg_id)
    for detail in data.pop("RegistreDetail"):
        field = detail.pop("TypeChamp")
        for value in detail.pop("Valeur"):
            apply_prop(context, entity, sanction, field, value)

    name = data.pop("Nom")
    # Entities that don't have a first name usually have their full name in the "Nom" field.
    if first_name is None:
        h.apply_name(
            entity,
            full=name,
            quiet=True,
        )
    else:
        h.apply_name(
            entity,
            first_name=first_name,
            tail_name=name,
            quiet=True,
        )
    entity.add("topics", "sanction")
    h.finalize_sanction(context, sanction, key=str(reg_id), checksum=checksum)
    context.emit(entity)
    context.emit(sanction)


def check_register_api(context: Context) -> None:
    """Warn if the register's own API serves data, so that we can switch back to it."""
    try:
        # The context's session retries with backoff, which would hold up every run
        # while the API is offline, so this makes a single attempt without it.
        with requests.get(
            REGISTER_API_URL,
            headers=HEADERS,
            timeout=REGISTER_API_TIMEOUT,
            stream=True,
        ) as res:
            res.raise_for_status()
            # The start of the file is enough to tell the register from a placeholder
            # page, without downloading all of it.
            start = next(res.iter_content(chunk_size=1024), b"")
    except requests.RequestException as exc:
        context.log.info("Register API is unavailable", error=str(exc))
        return
    if b'"Publications"' not in start:
        context.log.info("Register API does not serve the register")
        return
    context.log.warning(
        "The register API is working again. Switch the crawler back to it.",
        url=REGISTER_API_URL,
    )


def parse_portal_row(row: dict[str, Any]) -> dict[str, Any]:
    """Convert an open data portal row to the record structure of the register API.

    The record checksum covers the keys, so using the API's structure means that a
    designation isn't seen as modified because of where it was read from.
    """
    return {
        "IdRegistre": row.pop("idregistre"),
        "Nature": row.pop("nature"),
        "Nom": row.pop("nom"),
        "RegistreDetail": json.loads(row.pop("registredetail")),
    }


def crawl(context: Context) -> None:
    check_register_api(context)

    path = context.fetch_resource("source.json", context.data_url, headers=HEADERS)
    context.export_resource(path, JSON, title=context.SOURCE_TITLE)
    with open(path) as fh:
        rows = json.load(fh)

    for row in rows:
        record = parse_portal_row(row)
        context.audit_data(row)
        crawl_entity(context, record)
