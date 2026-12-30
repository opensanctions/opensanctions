import json
from datetime import datetime
from zoneinfo import ZoneInfo

from zavod import Context
from zavod import helpers as h
from zavod.helpers.html import split_html_newline_tags


def convert_date(date_str: str) -> str:
    # The source gives each date as midnight in Brussels.
    date = datetime.fromtimestamp(int(date_str) / 1000, tz=ZoneInfo("Europe/Brussels"))
    return date.date().isoformat()


def crawl(context: Context) -> None:
    headers = {
        "Content-Type": "application/json;charset=UTF-8",
        "Accept": "application/json",
    }
    data = {"ecOpCountryCode": None, "ecOpName": None, "page": 0, "take": 100}
    res = context.http.post(
        context.data_url,
        data=json.dumps(data),
        headers=headers,
    )
    res_data = json.loads(res.text.split("\n", 1)[1])
    for row in res_data["content"]:
        name = row.pop("ecOpName")
        comments = row.pop("comments", None)
        entity = context.make("Company")
        entity.id = context.make_id(name)
        name = name.split("*")
        entity.add("name", name)
        entity.add("address", row.pop("ecOpAddress"))
        entity.add("country", row.pop("ecOpCountryCode"))
        entity.add("country", row.pop("ecOpCountryName"))
        entity.add("topics", "debarment")

        sanction = h.make_sanction(context, entity)
        if comments:
            sanction.add("summary", "\n".join(split_html_newline_tags(comments)))
        sanction.add("reason", "\n".join(split_html_newline_tags(row.pop("grounds"))))
        sanction.add("provisions", row.pop("typeLabel"))
        sanction.add("startDate", convert_date(row.pop("from")))
        sanction.add("endDate", convert_date(row.pop("to")))

        context.emit(entity)
        context.emit(sanction)
        # print(row)
