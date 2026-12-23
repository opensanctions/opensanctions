from html import unescape
from typing import Any

from zavod import Context, Entity
from zavod import helpers as h

PROGRAM_KEY = "EU-ESMA"
PAGE_SIZE = 1000


def fetch_records(context: Context) -> list[dict[str, Any]]:
    """Page through all SARIS records in the register's Solr index."""
    # Child documents hold related instruments and historical dates.
    params: dict[str, Any] = {
        "q": "type_s:parent",
        "sort": "id asc",
        "rows": PAGE_SIZE,
        "start": 0,
        "wt": "json",
    }
    records: dict[str, dict[str, Any]] = {}
    while True:
        resp = context.fetch_json(context.data_url, params=params)
        total = resp["response"]["numFound"]
        docs = resp["response"]["docs"]
        for doc in docs:
            records[doc["id"]] = doc
        params["start"] += PAGE_SIZE
        if len(docs) == 0 or params["start"] >= total:
            break
    if len(records) != total:
        raise RuntimeError(f"Fetched {len(records)} SARIS records, expected {total}")
    return list(records.values())


def warn_broken_names(context: Context, entity: Entity) -> None:
    """Warn about names with U+FFFD, which need a `type.name` lookup."""
    for name in entity.get("name"):
        if "\ufffd" in name:
            context.log.warning("Name contains U+FFFD", entity_id=entity.id, name=name)


def crawl(context: Context) -> None:
    for row in fetch_records(context):
        isin = row.pop("instrumentIdentifier")
        if isin is None:
            context.log.warning("No ISIN", row=row)
            continue
        entity = h.make_security(context, isin)
        if entity is None:
            continue
        # Unescape twice: the register double-escapes some names.
        entity.add("name", unescape(unescape(row.pop("instrumentFullName", isin))))
        warn_broken_names(context, entity)

        sanction = h.make_sanction(
            context, entity, key=row.pop("id"), program_key=PROGRAM_KEY
        )
        sanction.add("provisions", row.pop("actionType"))
        reason = row.pop("reasonsForTheAction", None)
        sanction.add("reason", reason)
        sanction.add("description", row.pop("comments", None))
        sanction.add("startDate", row.pop("effectiveFrom"))
        sanction.add("country", row.pop("memberStateOfNotifyingCA"))
        sanction.set("authority", row.pop("notifyingCA"))
        end_date = row.pop("effectiveTo", None)
        sanction.add("endDate", end_date)
        if not end_date:
            topic = context.lookup_value("reason_topic", reason)
            if topic is None:
                context.log.warning("No topic defined for reason", reason=reason)
            entity.add("topics", topic)
        context.emit(sanction)
        issuer_id = row.pop("issuer", "").strip()
        if issuer_id != "":
            issuer = context.make("Organization")
            if len(issuer_id) == 20:
                issuer.id = f"lei-{issuer_id}"
                issuer.add("leiCode", issuer_id)
            else:
                issuer.id = context.make_id(issuer_id)
            # Unescape twice: some names are double-escaped, e.g. `SP&amp;Oacute;ŁKA`.
            issuer.add("name", unescape(unescape(row.pop("issuerName", ""))))
            warn_broken_names(context, issuer)
            context.emit(issuer)
            entity.add("issuer", issuer)

        context.emit(entity)
        context.audit_data(
            row,
            ignore=[
                "_root_",
                "_version_",
                "type_s",
                "collectorParent",
                "category",
                "status",
                "effectiveFromStr",
                "effectiveToStr",
                "historicalStatus",
                "markets",
                "timestamp",
                "onGoing",
            ],
        )
