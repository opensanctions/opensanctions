import csv
import json
from html import unescape
from pathlib import Path
from urllib.parse import urlencode

from normality import collapse_spaces
from rigour.mime.types import CSV

from zavod import Context, Entity
from zavod import helpers as h
from zavod.extract import zyte_api


def fetch_csv(context: Context) -> Path:
    # The search form is a Lightning component that reaches its Apex controller
    # through the Aura endpoint. Its "Download All" button calls the controller's
    # convertCSV method, which returns every published order as one CSV document,
    # so the whole dataset arrives in a single request. The server rejects an
    # empty aura.context but ignores the framework version, so a static context
    # is enough.
    message = {
        "actions": [
            {
                "id": "1;a",
                "descriptor": "apex://EDOSSearchFormController/ACTION$convertCSV",
                "callingDescriptor": "markup://c:EDOSSearchForm",
                "params": {},
            }
        ]
    }
    body = urlencode(
        {
            "message": json.dumps(message),
            "aura.context": json.dumps(
                {"mode": "PROD", "app": "siteforce:communityApp"}
            ),
            "aura.pageURI": "/s/searchform",
            "aura.token": "null",
        }
    ).encode("utf-8")
    # orders.fdic.gov serves its leaf certificate without the issuing
    # intermediate, which the zavod session cannot verify. Zyte can.
    result = zyte_api.fetch(
        context,
        zyte_api.ZyteAPIRequest(
            url="https://orders.fdic.gov/s/sfsites/aura?other.EDOSSearchForm.convertCSV=1",
            method="POST",
            body=body,
            headers={
                "Content-Type": "application/x-www-form-urlencoded; charset=UTF-8",
                "Referer": "https://orders.fdic.gov/s/searchform",
            },
        ),
    )
    # Aura wraps failures in a `*/{...}/*ERROR*/` envelope instead of JSON.
    if not result.response_text.startswith("{"):
        raise RuntimeError(f"Aura request failed: {result.response_text[:500]}")
    action = json.loads(result.response_text)["actions"][0]
    if action["state"] != "SUCCESS":
        raise RuntimeError(f"convertCSV failed: {action.get('error')}")

    path = context.get_resource_path("source.csv")
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        fh.write(action["returnValue"])
    context.export_resource(path, CSV, title=context.SOURCE_TITLE)
    return path


def clean(value: str | None) -> str | None:
    """Drop the placeholders the FDIC publishes in place of a withheld value.

    Runs of whitespace are collapsed first: the same name reaches the respondent
    and the institution column with different spacing, and the two have to match
    for a respondent to be recognised as one of the order's institutions.
    """
    if value is None:
        return None
    value = collapse_spaces(value)
    if value is None or len(value) == 0:
        return None
    # A withheld name is a run of asterisks whose length varies.
    if value.casefold() in ("n/a", "redacted", "none") or value.strip("*") == "":
        return None
    return value


def document_url(file_url: str | None) -> str | None:
    """Resolve the link to the order's PDF."""
    if file_url is None or file_url.startswith("http"):
        return file_url
    # Orders published before the FDIC moved the site to Salesforce carry a bare
    # document ID in the file column instead of a full link.
    return "https://orders.fdic.gov/sfc/servlet.shepherd/document/download/" + file_url


def split_cell(context: Context, value: str) -> list[str]:
    """Split one cell of a multi-value column into its per-respondent elements.

    HTML entities are resolved first because some of them (`&nbsp;`, `&sect;`)
    carry a semicolon of their own. A handful of single values contain a literal
    semicolon that survives that, and are listed in the `unsplit_cells` config.
    """
    if value.strip() in context.dataset.config["unsplit_cells"]:
        return [value.strip().removesuffix(";").strip()]
    value = unescape(value).strip()
    if len(value) == 0:
        return []
    parts = value.split(";")
    # Each element is followed by a separator, including the last one — except
    # in the rows where the FDIC's exporter drops the trailing semicolon.
    if len(parts[-1].strip()) == 0:
        parts.pop()
    return [part.strip() for part in parts]


def split_columns(
    context: Context, row: dict[str, str], columns: tuple[str, ...]
) -> list[dict[str, str | None]] | None:
    """Zip a group of parallel multi-value columns into one record per element.

    Returns None when the columns disagree on how many elements they hold, which
    means a value contained a separator of its own and the alignment is lost.
    """
    cells = {column: split_cell(context, row.pop(column)) for column in columns}
    lengths = {len(values) for values in cells.values()}
    if len(lengths) > 1:
        context.log.error(
            "Misaligned multi-value columns in order",
            columns=cells,
            docket=row.get("Docket Number"),
            url=row.get("File URL"),
        )
        return None
    return [
        {column: clean(values[index]) for column, values in cells.items()}
        for index in range(lengths.pop())
    ]


def crawl_bank(
    context: Context, record: dict[str, str | None]
) -> tuple[str, Entity] | None:
    """Build the insured institution an order concerns, keyed by its FDIC certificate."""
    name = record["Bank Name"]
    cert = record["Cert Number"]
    if name is None:
        return None
    if cert is not None and not cert.isdigit():
        context.log.warning("Unexpected FDIC certificate number", cert=cert, bank=name)
        cert = None
    # A handful of records carry 0 where the certificate number is unknown.
    if cert == "0":
        cert = None

    entity = context.make("Company")
    entity.id = (
        context.make_id("cert", cert)
        if cert is not None
        else context.make_id("company", name)
    )
    entity.add("name", name)
    entity.add("registrationNumber", cert)
    entity.add("topics", "fin.bank")
    address = h.make_address(
        context,
        city=record["Bank City"],
        state=record["Bank State"],
        country_code="us",
    )
    h.copy_address(entity, address)
    return name, entity


def crawl_respondent(
    context: Context,
    record: dict[str, str | None],
    banks: dict[str, Entity],
) -> tuple[Entity, str | None] | None:
    """Build the person or company an order was directed at."""
    name = record["Respondent"]
    if name is None:
        return None

    bank = banks.get(name.casefold())
    if bank is not None:
        schema = "Company"
    else:
        schema = "LegalEntity"

    entity = context.make(schema)
    # The ID does not encode the schema, so reclassifying a respondent through
    # the lookup later leaves its identity where it was.
    entity.id = bank.id if bank is not None else context.make_id("respondent", name)
    entity.add("name", name)
    entity.add("country", "us")
    entity.add("licenseNumber", record["NMLS ID"])
    # Where the FDIC writes prose in place of a restitution figure, that
    # sentence is the source's own and is kept as it stands.
    return entity, record["Restitution Comment"]


def is_closing_order(context: Context, categories: list[str]) -> bool:
    """Whether an order only records the end of a measure instead of imposing one.

    The FDIC publishes the document that terminates, withdraws or dismisses an
    action as a record of its own, alongside the action it closes. Such a
    record imposes nothing, and it is not the dataset's record of the end
    either: where the FDIC means an action to have ended, it writes the
    termination date onto that action's own row, which is where the crawler
    reads it. These rows are therefore skipped rather than emitted.

    An order filed under several categories is closing only when all of them
    are: where one part of it is terminated and another adjudicated, the rest
    of the measure stands.
    """
    if len(categories) == 0:
        return False
    for category in categories:
        # `required: true` on the lookup, so an unknown category raises.
        result = context.lookup("category", category)
        if result is None or result.value != "closing":
            return False
    return True


def crawl_order(context: Context, row: dict[str, str]) -> None:
    # Taken before the columns are popped, so it covers the whole published
    # record. The FDIC dates neither the publication of an order nor its later
    # amendment, so both are dated by observation instead.
    checksum = h.record_hash(row)
    title = clean(unescape(row.pop("Order Title")))
    issued_date = clean(row.pop("Issued Date"))
    docket_number = clean(row.pop("Docket Number"))
    categories = h.multi_split(row.pop("Category"), [";"])
    file_url = document_url(clean(row.pop("File URL")))

    # A few rows carry nothing but a docket number and the names the
    # proceeding was opened against: no title, no date, no category and no
    # document. They record no measure, and a sanction built from one would
    # hold no date at all and so read as being in force. Every proceeding they
    # name is published in full on its own rows, so passing over them loses
    # nothing.
    if (
        title is None
        and issued_date is None
        and len(categories) == 0
        and file_url is None
    ):
        return

    # A closing order is the FDIC's record that a measure ended, published
    # beside the action it closes. The end of that measure already reaches us
    # as the termination date on the action's own row, so emitting the closing
    # document would only add a second, start-less sanction repeating a date
    # we hold — against entities that, being closed, carry no risk.
    if is_closing_order(context, categories):
        return

    termination_date = clean(row.pop("Termination Date"))
    types = h.multi_split(row.pop("Action Type"), [";"])
    # Where an order concerns several respondents or several institutions,
    # these columns hold one semicolon-separated value per respondent or per
    # institution, in matching order.
    bank_records = split_columns(
        context, row, ("Bank Name", "Bank City", "Bank State", "Cert Number")
    )
    respondent_records = split_columns(
        context, row, ("Respondent", "NMLS ID", "Restitution Comment")
    )
    # The file name is the name of the PDF on the FDIC's side, which adds
    # nothing beyond the URL it is served at. The civil money penalty and the
    # restitution amount are left alone: a Sanction has no property to hold a
    # sum of money, and a figure written into one of its text properties would
    # bury structured data in prose that nobody can query or validate.
    context.audit_data(row, ignore=["File Name", "CMP Amount", "Restitution Amount"])

    # Orders are identified by the document they were published as. The few
    # without one are keyed on their docket number, which the FDIC assigns once
    # and keeps.
    key = file_url or docket_number
    if key is None:
        context.log.error(
            "Order has neither a document nor a docket number",
            title=title,
            issued_date=issued_date,
        )
        return

    article = None
    if file_url is not None:
        article = h.make_article(
            context, file_url, title=title, published_at=issued_date
        )

    banks: dict[str, Entity] = {}
    for bank_record in bank_records or []:
        named_bank = crawl_bank(context, bank_record)
        if named_bank is None:
            continue
        bank_name, bank = named_bank
        banks[bank_name.casefold()] = bank

    entities: list[Entity] = []
    for respondent_record in respondent_records or []:
        result = crawl_respondent(context, respondent_record, banks)
        # Respondents whose identity the FDIC withheld have no name left.
        if result is None:
            continue
        entity, restitution_comment = result
        sanction = h.make_sanction(
            context,
            entity,
            key=key,
            start_date=issued_date,
            end_date=termination_date,
        )
        # One order can carry a docket number per respondent or per count.
        sanction.add("authorityId", h.multi_split(docket_number, [",", ";", " and "]))
        # The FDIC publishes an order on the day it issues it, so the issue date
        # dates the listing. Set here rather than through
        # `effective_on_listing`, which `finalize_sanction` applies only after
        # the observation has already filled an empty listingDate with the date
        # we first saw the order.
        sanction.add("listingDate", issued_date)
        sanction.add("summary", title)
        sanction.add("sourceUrl", file_url)
        sanction.add("description", restitution_comment)
        sanction.add("provisions", types)
        sanction.add("provisions", categories)
        # The respondent carries the risk only while the measure is in force.
        if h.is_active(sanction):
            entity.add("topics", "reg.action")
        # Every respondent on an order shares the order's identity and content:
        # the order is the unit the FDIC publishes and amends, so a change to it
        # dates an amendment for each of the respondents it names.
        h.finalize_sanction(context, sanction, key=key, checksum=checksum)
        context.emit(sanction)
        entities.append(entity)

    documented: set[str] = set()
    for entity in list(banks.values()) + entities:
        context.emit(entity)
        assert entity.id is not None, entity
        if article is not None and entity.id not in documented:
            documented.add(entity.id)
            context.emit(h.make_documentation(context, entity, article))
    if article is not None:
        context.emit(article)


def crawl(context: Context) -> None:
    # Enforcement crawlers normally drop anything older than
    # `h.within_max_age` allows, to keep decades of spent notices out of the
    # data. That filter is deliberately not applied here. A removal and
    # prohibition order under section 8(e) bars a person from banking until the
    # regulators consent in writing, so it stays in force until the FDIC
    # publishes a termination, however old it is. Most orders are old — 94% were
    # issued more than five years ago — and over half of all the measures
    # recorded here have no end date, so an age cut would discard the greater
    # part of the risk this dataset exists to carry. Whether a respondent is
    # still exposed is decided by `h.is_active` on each order's own dates
    # instead, which leaves a terminated order in the data without a risk topic.
    path = fetch_csv(context)
    with open(path, encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        assert reader.fieldnames is not None, path
        # The FDIC writes its header with a space after each comma.
        reader.fieldnames = [field.strip() for field in reader.fieldnames]
        for row in reader:
            crawl_order(context, row)
