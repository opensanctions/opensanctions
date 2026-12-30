import re

from zavod import Context
from zavod import helpers as h

# The word boundaries keep markers from matching inside names, such as "aka" in
# "MAKAWI".
SPLITS = re.compile(
    r"\ba\.k\.a\.?|\baka\b|\bf/k/a\b|\balso known as\b|\(formerly (?:known as )?"
    r"|, also d\.b\.a\.|\(currently (?:d/b/a)?|\bd/b/a\b|\(name change from\b"
    r"|, as the successor or assign to\b",
    re.IGNORECASE,
)


def clean_name(text: str) -> list[str]:
    text = text.replace("M/S", "MS")
    clean_names = []
    for name in SPLITS.split(text):
        if "*" in name:
            name, _ = name.rsplit("*", 1)
        # name = re.sub(r'\* *\d{1,4}$', '', name)
        name = name.strip(")").strip("(").strip(",")
        name = name.strip()
        # A name that starts with a marker has no text before it.
        if name:
            clean_names.append(name)
    return clean_names


def crawl(context: Context) -> None:
    url = context.data_url
    assert (
        context.dataset.data is not None and context.dataset.data.api_key is not None
    ), "API key is required for this dataset"
    headers: dict[str, str] = {"apikey": context.dataset.data.api_key}
    response = context.fetch_json(url, headers=headers)
    # TODO write this out to a source.json
    for data in response["response"]["ZPROCSUPP"]:
        # context.inspect(data)
        entity = context.make("LegalEntity")
        name = data.get("SUPP_NAME")
        ent_id = data.get("SUPP_ID")
        entity.id = context.make_slug(ent_id)
        names = clean_name(name)
        entity.add("name", names[0])
        entity.add("topics", "debarment")
        entity.add("country", data.get("COUNTRY_NAME"))
        for name in names[1:]:
            entity.add("alias", name)

        address = h.make_address(
            context,
            street=data.get("SUPP_ADDR"),
            city=data.get("SUPP_CITY"),
            country=data.get("COUNTRY_NAME"),
            key=entity.id,
        )
        h.apply_address(context, entity, address)

        sanction = h.make_sanction(context, entity)
        sanction.add("program", data.get("DEBAR_REASON"))
        h.apply_date(sanction, "startDate", data.get("DEBAR_FROM_DATE"))
        h.apply_date(sanction, "endDate", data.get("DEBAR_TO_DATE"))
        context.emit(entity)
        context.emit(sanction)
