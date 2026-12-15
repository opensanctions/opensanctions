import csv
import html
import json
import re
import time
import zipfile
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from io import TextIOWrapper
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urldefrag

from followthemoney.types import registry
from lxml import etree
from lxml import html as lxml_html
from normality import slugify
from requests import exceptions as req_exc
from rigour.ids import EIN, LEI
from rigour.mime.types import ZIP
from rigour.names import extract_org_types, is_name, name_split_phrases

from zavod import Context, settings
from zavod import helpers as h


def cik_id(cik: str) -> str:
    """Build the dataset-independent entity ID for a 10-digit, zero-padded CIK."""
    return f"us-sec-cik-{cik}"


# Register of filers, from the bulk submissions.zip ----------------------------

ENTITY_TYPES = {"operating", "investment", "other"}
ANNUAL_FORMS = {"10-K", "10-K/A", "10-KT", "10-KT/A"}
IGNORE = [
    "filings",
    "category",
    "description",
    "exchanges",
    "fiscalYearEnd",
    "flags",
    "insiderTransactionForIssuerExists",
    "insiderTransactionForOwnerExists",
    "investorWebsite",
    "ownerOrg",
    "phone",
    "tickers",
    "website",
]


@dataclass
class AnnualReport:
    """A 10-K filing whose Exhibit 21 lists the filer's subsidiaries."""

    cik: str
    name: str
    accession: str
    date: str
    primary_document: str

    @property
    def base_url(self) -> str:
        return f"https://www.sec.gov/Archives/edgar/data/{int(self.cik)}/{self.accession.replace('-', '')}"


def fetch_bulk(context: Context, name: str, url: str) -> Path:
    """Download a large file, resuming when the server drops the connection."""
    path = context.get_resource_path(name)
    # Reuse a completed download, as fetch_resource does.
    if path.exists():
        return path
    path.parent.mkdir(parents=True, exist_ok=True)
    partial = path.with_name(f"{path.name}.part")
    partial.unlink(missing_ok=True)
    total: int | None = None
    for _ in range(10):
        offset = partial.stat().st_size if partial.exists() else 0
        headers = {"Range": f"bytes={offset}-"} if offset else {}
        try:
            with context.http.get(url, headers=headers, stream=True) as res:
                res.raise_for_status()
                if offset and res.status_code != 206:
                    raise ValueError(f"Server ignored range request: {url}")
                if total is None:
                    total = int(res.headers["Content-Length"])
                with open(partial, "ab") as fh:
                    for chunk in res.iter_content(chunk_size=1 << 20):
                        fh.write(chunk)
        except (req_exc.ChunkedEncodingError, req_exc.ConnectionError) as exc:
            size = partial.stat().st_size if partial.exists() else 0
            context.log.info(
                "Download interrupted, resuming", size=size, error=str(exc)
            )
            continue
        if partial.stat().st_size != total:
            raise ValueError(f"Incomplete download: {url}")
        partial.replace(path)
        return path
    raise RuntimeError(f"Download kept failing: {url}")


def resolve_location(
    context: Context, code: str | None, desc: str | None
) -> str | None:
    """Map an EDGAR state or country code to a country code."""
    if code is None or code == "":
        return None
    res = context.lookup("edgar_location", code.upper())
    if res is not None:
        return res.value
    country = registry.country.clean_text(desc) if desc is not None else None
    if country is None:
        context.log.warning("Unknown EDGAR location code", code=code, description=desc)
    return country


def make_address(context: Context, addr: dict[str, Any] | None) -> str | None:
    if addr is None:
        return None
    street = addr.pop("street1")
    street2 = addr.pop("street2")
    city = addr.pop("city")
    postal_code = addr.pop("zipCode")
    code = addr.pop("stateOrCountry")
    desc = addr.pop("stateOrCountryDescription")
    foreign_state = addr.pop("foreignStateTerritory")
    context.audit_data(addr, ignore=["isForeignLocation", "country", "countryCode"])
    if street is None and city is None:
        return None
    country_code = resolve_location(context, code, desc)
    state = code.upper() if country_code == "us" and code else foreign_state
    return h.format_address(
        street=street,
        street2=street2,
        city=city,
        postal_code=postal_code,
        state=state,
        country_code=country_code,
    )


def crawl_filer(context: Context, data: dict[str, Any], cutoff: str) -> str | None:
    dates: list[str] = data["filings"]["recent"]["filingDate"]
    if len(dates) == 0 or max(dates) < cutoff:
        return None

    raw_cik: str = data.pop("cik")
    if not raw_cik.isdigit() or len(raw_cik) > 10:
        raise ValueError(f"Invalid CIK: {raw_cik!r}")
    cik = raw_cik.zfill(10)
    entity_type = data.pop("entityType")
    if entity_type not in ENTITY_TYPES:
        raise ValueError(f"Unknown entity type {entity_type!r} for CIK {cik}")

    raw_ein = data.pop("ein")
    # Foreign filers and individuals carry placeholders like 000000000.
    ein = EIN.normalize(raw_ein) if raw_ein else None
    sic = data.pop("sic") or None
    jurisdiction = resolve_location(
        context,
        data.pop("stateOfIncorporation") or None,
        data.pop("stateOfIncorporationDescription") or None,
    )
    has_company_signal = ein is not None or sic is not None or jurisdiction is not None
    if entity_type == "operating" or (entity_type == "other" and has_company_signal):
        schema = "Company"
    else:
        schema = "LegalEntity"

    entity = context.make(schema)
    entity.id = cik_id(cik)
    entity.add("name", data.pop("name"))
    entity.add("cikCode", cik)
    entity.add("taxNumber", ein)
    entity.add("jurisdiction", jurisdiction)
    entity.add("sector", data.pop("sicDescription") or None)
    # Free-text field: holds phone numbers, fund names and "N/A" as often as LEIs.
    raw_lei = data.pop("lei")
    entity.add("leiCode", LEI.normalize(raw_lei) if raw_lei else None)
    for former in data.pop("formerNames"):
        entity.add("previousName", former["name"])
    addresses: dict[str, Any] = data.pop("addresses")
    for kind in ("business", "mailing"):
        entity.add("address", make_address(context, addresses.pop(kind, None)))
    context.audit_data(addresses)
    context.audit_data(data, ignore=IGNORE)
    context.emit(entity)
    return cik


def collect_reports(
    zf: zipfile.ZipFile, cik: str, name: str, filings: dict[str, Any], cutoff: str
) -> list[AnnualReport]:
    """List the filer's 10-Ks since the cutoff, including paginated older filings."""
    pages: list[dict[str, Any]] = [filings["recent"]]
    for page in filings["files"]:
        if page["filingTo"] >= cutoff:
            pages.append(json.loads(zf.read(page["name"])))
    reports: list[AnnualReport] = []
    for page in pages:
        rows = zip(
            page["form"],
            page["accessionNumber"],
            page["filingDate"],
            page["primaryDocument"],
        )
        for form, accession, date, document in rows:
            if form in ANNUAL_FORMS and date >= cutoff:
                reports.append(AnnualReport(cik, name, accession, date, document))
    return reports


def crawl_register(context: Context) -> tuple[set[str], list[AnnualReport]]:
    """Emit every CIK with a filing in the last five years.

    Returns the emitted CIKs and the annual reports of the last 18 months."""
    path = fetch_bulk(context, "submissions.zip", context.data_url)
    context.export_resource(path, ZIP, title=context.SOURCE_TITLE)
    cutoff = h.backdate(settings.RUN_TIME, timedelta(days=5 * 365))
    reports_cutoff = h.backdate(settings.RUN_TIME, timedelta(days=548))
    emitted: set[str] = set()
    reports: list[AnnualReport] = []
    skipped = 0
    with zipfile.ZipFile(path, "r") as zf:
        for name in zf.namelist():
            # CIK##########-submissions-NNN.json hold older filing pages only.
            if not name.startswith("CIK") or "-submissions-" in name:
                continue
            data = json.loads(zf.read(name))
            filings: dict[str, Any] = data["filings"]
            filer_name: str = data["name"]
            cik = crawl_filer(context, data, cutoff)
            if cik is None:
                skipped += 1
                continue
            emitted.add(cik)
            reports.extend(
                collect_reports(zf, cik, filer_name, filings, reports_cutoff)
            )
    context.log.info("Filers without a recent filing", skipped=skipped)
    return emitted, reports


# Insider roles, from the Forms 3/4/5 quarterly data sets ----------------------

ROLE_RE = re.compile(r"Director|Officer|TenPercentOwner|Other")
QUARTER_RE = re.compile(r"(\d{4})q([1-4])_form345\.zip$")


@dataclass
class Relation:
    """An insider role of one owner at one issuer, merged across all filings."""

    issuer: str
    owner: str
    kind: str
    date: str
    roles: set[str] = field(default_factory=set)
    remarks: set[str] = field(default_factory=set)


def read_tsv(zf: zipfile.ZipFile, name: str) -> Iterator[dict[str, str]]:
    with zf.open(name) as fh:
        text = TextIOWrapper(fh, encoding="utf-8")
        yield from csv.DictReader(text, delimiter="\t", quoting=csv.QUOTE_NONE)


def parse_roles(value: str) -> list[str]:
    # Usually comma-joined, but also concatenated, e.g. "TenPercentOwnerOther".
    roles = ROLE_RE.findall(value)
    if ROLE_RE.sub("", value).strip(", ") != "":
        raise ValueError(f"Unknown reporting owner relationship: {value!r}")
    return roles


def quarter_files(context: Context, cutoff: str) -> list[tuple[str, str]]:
    """List the Forms 3/4/5 quarterly ZIPs whose quarter ends after the cutoff."""
    # File paths differ between quarters, so the links are read off the page.
    doc = context.fetch_html(
        "https://www.sec.gov/data-research/sec-markets-data/insider-transactions-data-sets",
        absolute_links=True,
        cache_days=1,
    )
    files: dict[str, str] = {}
    for link in h.xpath_elements(doc, ".//a[contains(@href, '_form345.zip')]"):
        url = link.get("href")
        match = QUARTER_RE.search(url or "")
        if url is None or match is None:
            raise ValueError(f"Unexpected data set link: {url!r}")
        year, quarter = int(match.group(1)), int(match.group(2))
        next_start = f"{year + quarter // 4}-{(quarter % 4) * 3 + 1:02d}-01"
        if next_start > cutoff:
            files[match.group(0)] = url
    if len(files) == 0:
        raise ValueError("No Forms 3/4/5 data sets found")
    return sorted(files.items())


def crawl_insider_file(
    context: Context,
    path: Path,
    relations: dict[tuple[str, str, str], Relation],
    emitted: set[str],
    issuers: set[str],
) -> None:
    with zipfile.ZipFile(path, "r") as zf:
        filings: dict[str, tuple[str, str, str]] = {}
        for row in read_tsv(zf, "SUBMISSION.tsv"):
            issuer = row["ISSUERCIK"].zfill(10)
            date = datetime.strptime(row["FILING_DATE"], "%d-%b-%Y").date().isoformat()
            filings[row["ACCESSION_NUMBER"]] = (issuer, date, row["REMARKS"])
            if issuer not in issuers:
                # Section 16 issuers have listed equity. Emitting them as Company
                # also makes funds the register typed LegalEntity a valid
                # Ownership asset.
                company = context.make("Company")
                company.id = cik_id(issuer)
                company.add("name", row["ISSUERNAME"])
                company.add("cikCode", issuer)
                context.emit(company)
                issuers.add(issuer)
                emitted.add(issuer)

        for row in read_tsv(zf, "REPORTINGOWNER.tsv"):
            issuer, date, remarks = filings[row["ACCESSION_NUMBER"]]
            owner = row["RPTOWNERCIK"].zfill(10)
            if owner not in emitted:
                stub = context.make("LegalEntity")
                stub.id = cik_id(owner)
                stub.add("name", row["RPTOWNERNAME"])
                stub.add("cikCode", owner)
                context.emit(stub)
                emitted.add(owner)
            # Titles and remarks carry HTML entities such as &#8211;.
            title = html.unescape(row["RPTOWNER_TITLE"]).strip()
            remark = None
            if title.lower() == "see remarks":
                # Usually the title itself, sometimes with footnote prose appended.
                remark = html.unescape(remarks).strip()
                title = remark if len(remark) <= registry.string.max_length else ""
            for kind in parse_roles(row["RPTOWNER_RELATIONSHIP"]):
                key = (issuer, owner, kind)
                rel = relations.get(key)
                if rel is None:
                    rel = relations[key] = Relation(issuer, owner, kind, date)
                rel.date = max(rel.date, date)
                if kind == "Officer" and title:
                    rel.roles.add(title)
                if kind == "Officer" and remark:
                    rel.remarks.add(remark)
                elif kind == "Other" and row["RPTOWNER_TXT"]:
                    rel.roles.add(row["RPTOWNER_TXT"])


def emit_relation(context: Context, rel: Relation) -> None:
    if rel.kind in ("Director", "Officer"):
        schema, owner_prop, issuer_prop = "Directorship", "director", "organization"
    elif rel.kind == "TenPercentOwner":
        schema, owner_prop, issuer_prop = "Ownership", "owner", "asset"
    else:
        schema, owner_prop, issuer_prop = "UnknownLink", "subject", "object"
    entity = context.make(schema)
    entity.id = context.make_id(rel.issuer, rel.owner, rel.kind)
    entity.add(owner_prop, cik_id(rel.owner))
    entity.add(issuer_prop, cik_id(rel.issuer))
    entity.add("role", sorted(rel.roles) or rel.kind)
    entity.add("summary", sorted(rel.remarks))
    # Forms 3/4/5 do not state when a role began or ended; this is the latest filing.
    entity.add("date", rel.date)
    context.emit(entity)


def crawl_insiders(context: Context, emitted: set[str]) -> None:
    """Link directors, officers and major owners to issuers over the last five years."""
    cutoff = h.backdate(settings.RUN_TIME, timedelta(days=5 * 365))
    relations: dict[tuple[str, str, str], Relation] = {}
    issuers: set[str] = set()
    for file_name, url in quarter_files(context, cutoff):
        context.log.info("Parsing insider data set", file=file_name)
        path = context.fetch_resource(f"form345/{file_name}", url)
        crawl_insider_file(context, path, relations, emitted, issuers)
    for rel in relations.values():
        emit_relation(context, rel)
    context.log.info("Insider relations", relations=len(relations))


# Subsidiaries, from Exhibit 21 of annual reports ------------------------------

# Filings never change once accepted, so exhibits and found exhibit links are kept
# for as long as the filing stays in the 18-month window.
EX21_CACHE_DAYS = 550
# Filings without a found EX-21 are looked up again monthly, so fixes to the
# lookup reach them.
EX21_MISSING_CACHE_DAYS = 30
# The SEC throttles sustained crawling well below its published request limit.
SEC_MIN_INTERVAL = 1.0
EX21_ROW = re.compile(r"^\s*21(\.\d+)?\b")
SUBSIDIARY_RE = re.compile(r"subsidiar", re.I)
NAME_HEAD = re.compile(r"\b(name|subsidiar|entity|entities)", re.I)
JUR_HEAD = re.compile(
    r"(jurisdiction|incorporat|organi[sz]|state|country|domicile|formation|laws of|location)",
    re.I,
)
PCT_HEAD = re.compile(r"(%|percent|owner|interest|held)", re.I)
PCT_CELL = re.compile(r"^(\d{1,3}(?:\.\d+)?)\s*%")
# A share without the percent sign, in a column headed "% held".
PCT_BARE = re.compile(r"^(\d{1,3}(?:\.\d+)?)$")
FOOTNOTE = re.compile(r"(?:\s*(?:\*|\(\d{1,2}\)|\(\w\)|\d\)))+\s*$")
ENUM_CELL = re.compile(r"^(\(?\d{1,4}[.)]?|\(?[a-zA-Z][.)]|[●•·▪\-–*+†‡]+)$")
JUR_PREFIX = re.compile(
    r"^(an?\s+|the\s+)?((state|commonwealth|province|republic|kingdom)\s+of\s+)?",
    re.I,
)
# "incorporated on June 23, 1994 in TX", "a corporation of Delaware"
JUR_PHRASE = re.compile(
    r"\b(?:incorporated|organized|formed|chartered)\b.*?\bin\s+(?:the\s+)?(.+?)"
    r"(?:\s+and\b.*)?$|\b(?:corporation|company|partnership)\s+of\s+(.+)$",
    re.I,
)
# Separators between a name and its jurisdiction within a single cell.
NAME_PLACE_SEP = re.compile(r"\s*\(|,\s+|\s+[-–]\s+")
JUR_SUFFIX = re.compile(
    r"\s+(limited liability company|limited partnership|general partnership|"
    r"corporation|partnership|company|statutory trust|business trust|trust|"
    r"limited|llc|lp|corp\.?|inc\.?)\b.*$",
    re.I,
)
TRAILING_PAREN = re.compile(r"^(.*\S)\s*\(([^()]+)\)\s*$")
OWNED_TAIL = re.compile(r",?\s+an?\s+[\d.]+\s*%[- ]?owned\b.*$", re.I)
# The cover page of a Form 10-K, which some filers link to in place of its EX-21.
ANNUAL_REPORT_COVER = re.compile(
    r"annual\s+report\s+pursuant\s+to\s+section\s+13\s+or\s+15\s*\(d\)", re.I
)
# Elements that start a new line within a table cell.
LINE_TAGS = {"p", "div", "br", "li", "h1", "h2", "h3", "h4", "h5", "h6"}
# Zero-width space, non-joiner, joiner, word joiner and BOM, plus the space that
# joins split segments.
INVISIBLE = "\u200b\u200c\u200d\u2060\ufeff "
# rigour's alias markers ("dba", "f/k/a", "trading as"). A bare "former" also starts
# names like "Former Holdings Inc.".
NAME_MARKERS = {p.lower() for p in name_split_phrases()} - {"former"}
# Dotted and closed-up forms that rigour's list lacks.
NAME_MARKERS |= {"d.b.a.", "f.k.a.", "fka"}
# The markers of a former name; the others mark a name in use.
FORMER_MARKERS = {
    "earlier known as",
    "f.k.a.",
    "f/k/a",
    "fka",
    "formerly",
    "formerly known as",
    "previously known as",
}
NAME_MARK = re.compile(
    r"^\(?\s*("
    + "|".join(re.escape(m) for m in sorted(NAME_MARKERS, key=len, reverse=True))
    + r")(?![\w/])[\s:]*",
    re.I,
)
# Rejected rows that are sentences, e.g. notes on ownership below the table.
PROSE = re.compile(r"\b(is|are|was|were|has|have|our|we)\b")


class Pacer:
    """Space out requests to the SEC, following its fair-access policy."""

    def __init__(self) -> None:
        self.last = 0.0

    def wait(self) -> None:
        delay = SEC_MIN_INTERVAL - (time.monotonic() - self.last)
        if delay > 0:
            time.sleep(delay)
        self.last = time.monotonic()


def parse_html(text: str, url: str) -> etree._Element:
    # lxml refuses str input that carries an XML encoding declaration, which
    # inline XBRL documents start with.
    doc = lxml_html.fromstring(re.sub(r"^\s*<\?xml[^>]*\?>", "", text))
    if not isinstance(doc, lxml_html.HtmlElement):
        raise ValueError(f"Not an HTML document: {url}")
    # Exhibit indexes link to documents by relative paths.
    doc.make_links_absolute(url)
    parsed: etree._Element = doc
    return parsed


def archive_link(href: str | None) -> str | None:
    """Normalise a link to an EDGAR archive document, dropping the iXBRL viewer."""
    if href is None:
        return None
    # A percent-encoded absolute link ("https%3A%2F%2Fwww.sec.gov%2FArchives...")
    # is resolved as relative to the filing directory.
    if "%3A%2F%2F" in href.upper():
        href = unquote(href)
    marker = "sec.gov/Archives/edgar/data/"
    if marker not in href:
        return None
    href = href.replace("/ix?doc=", "/").replace("http://", "https://")
    # Check Point link protection: "https://protect.checkpoint.com/v2/r01/___https:/
    # www.sec.gov/Archives/...htm___.YzJ1...".
    href = href.split("___.")[0]
    # Keep only the last archive URL: "C:/Inet/DocViewServlet?...&docName=http:/www.
    # sec.gov/Archives/...", ".../000119312526128949/https://www.sec.gov/Archives/..."
    start = href.rfind(marker)
    host = "www." if href[:start].endswith("www.") else ""
    return f"https://{host}{href[start:]}"


@dataclass
class Line:
    """One line of a table cell, with a dba or former-name marker stripped."""

    raw: str
    text: str
    kind: str  # "plain", "alias" or "former"


Cell = list[Line]


def cell_lines(cell: etree._Element) -> Cell:
    """Split a table cell into its lines, as the exhibit renders them."""
    segments: list[list[tuple[str, bool]]] = [[]]

    def walk(el: etree._Element, italic: bool) -> None:
        # Comments and processing instructions carry no cell text.
        if not isinstance(el.tag, str):
            return
        style = (el.get("style") or "").replace(" ", "").lower()
        italic = italic or el.tag in ("i", "em") or "font-style:italic" in style
        if el.tag in LINE_TAGS and segments[-1]:
            segments.append([])
        if el.text:
            segments[-1].append((el.text, italic))
        for child in el:
            walk(child, italic)
            if child.tail:
                segments[-1].append((child.tail, italic))
        if el.tag in LINE_TAGS and segments[-1]:
            segments.append([])

    walk(cell, False)
    lines: Cell = []
    first_italic: bool | None = None
    for segs in segments:
        raw = " ".join("".join(t for t, _ in segs).split())
        # Spacer paragraphs hold only zero-width characters, which str.split()
        # keeps; counted as lines, they misalign multi-line cells.
        if raw.strip(INVISIBLE) == "":
            continue
        italic = all(i for t, i in segs if t.strip())
        if first_italic is None:
            first_italic = italic
        text, kind = raw, "plain"
        marker = NAME_MARK.match(raw)
        if marker is not None:
            kind = "former" if marker.group(1).lower() in FORMER_MARKERS else "alias"
            text = raw[marker.end() :]
            # "(formerly Acme Corp.)"
            if raw.startswith("("):
                text = text.removesuffix(")")
            text = text.strip(" ,;")
        elif italic and not first_italic:
            # "names under which each subsidiary does business (in italics)"
            kind = "alias"
        if text == "":
            text, kind = raw, "plain"
        lines.append(Line(raw, text, kind))
    return lines


def cell_text(cell: Cell) -> str:
    return " ".join(line.raw for line in cell)


def cells_text(row: etree._Element) -> list[str]:
    return [cell_text(cell_lines(c)) for c in h.xpath_elements(row, "./td|./th")]


def find_referenced_ex21(context: Context, pacer: Pacer, url: str) -> list[str]:
    """Follow the exhibit index link of an EX-21 incorporated from an older filing."""
    pacer.wait()
    text = context.fetch_text(url)
    if text is None:
        raise ValueError(f"Empty filing document: {url}")
    doc = parse_html(text, url)
    urls: list[str] = []
    for row in h.xpath_elements(doc, ".//tr"):
        cells = [c for c in cells_text(row) if c]
        if len(cells) == 0 or EX21_ROW.match(cells[0]) is None:
            continue
        if SUBSIDIARY_RE.search(" ".join(cells)) is None:
            continue
        for link in h.xpath_elements(row, ".//a[@href]"):
            target = archive_link(link.get("href"))
            if target is not None and target not in urls:
                urls.append(target)
    return urls


def clean_ex21_urls(urls: list[str], primary_url: str) -> list[str]:
    """Normalise EX-21 links, including those cached before a link fix."""
    cleaned: list[str] = []
    for url in urls:
        target = archive_link(url)
        # "Subsidiaries of the Registrant: Refer to page 2 of this Form 10-K"
        # links to an anchor in the annual report itself, not to an exhibit.
        if target is None or urldefrag(target).url == primary_url:
            continue
        if target not in cleaned:
            cleaned.append(target)
    return cleaned


def find_ex21_urls(context: Context, pacer: Pacer, report: AnnualReport) -> list[str]:
    key = f"ex21-urls:{report.accession}"
    cached = context.cache.get_json(key, max_age=EX21_CACHE_DAYS)
    if cached == []:
        cached = context.cache.get_json(key, max_age=EX21_MISSING_CACHE_DAYS)
    primary_url = f"{report.base_url}/{report.primary_document}"
    if cached is not None:
        return clean_ex21_urls([str(u) for u in cached], primary_url)
    pacer.wait()
    index_url = f"{report.base_url}/{report.accession}-index.htm"
    doc = context.fetch_html(index_url, absolute_links=True)
    urls: list[str] = []
    for row in h.xpath_elements(doc, ".//table[@class='tableFile']//tr"):
        cells = h.xpath_elements(row, "./td")
        if len(cells) < 4 or not h.element_text(cells[3]).upper().startswith("EX-21"):
            continue
        for link in h.xpath_elements(cells[2], ".//a[@href]"):
            target = archive_link(link.get("href"))
            if target is not None and target not in urls:
                urls.append(target)
    if len(urls) == 0 and report.primary_document:
        urls = find_referenced_ex21(context, pacer, primary_url)
    context.cache.set_json(key, urls)
    return clean_ex21_urls(urls, primary_url)


def fetch_ex21(context: Context, pacer: Pacer, url: str) -> etree._Element:
    key = f"ex21-doc:{url}"
    text = context.cache.get(key, max_age=EX21_CACHE_DAYS)
    if text is None:
        pacer.wait()
        text = context.fetch_text(url)
        if text is None:
            raise ValueError(f"Empty EX-21 response: {url}")
        # Some exhibits contain NUL bytes, which PostgreSQL text fields reject.
        text = text.replace("\x00", "")
        context.cache.set(key, text)
    return parse_html(text, url)


@dataclass
class SubsidiaryRow:
    name: str
    jurisdiction: str | None
    country: str | None
    percent: str | None
    aliases: list[str] = field(default_factory=list)
    previous_names: list[str] = field(default_factory=list)

    def add_marked(self, lines: list[Line]) -> None:
        self.aliases.extend(ln.text for ln in lines if ln.kind == "alias")
        self.previous_names.extend(ln.text for ln in lines if ln.kind == "former")


def resolve_place(context: Context, value: str) -> str | None:
    value = value.strip(" .,;:")
    if value == "":
        return None
    # Short words in prose match ISO codes: "as", "and", "it", "de".
    if len(value) <= 3 and not value.isupper():
        return None
    # Two-letter codes are US states: "DE" is Delaware, not Germany.
    if re.fullmatch(r"[A-Z]{2}|[A-Z]\.[A-Z]\.", value):
        res = context.lookup("edgar_location", value.replace(".", ""))
        return res.value if res is not None else None
    return registry.country.clean_text(value)


def resolve_jurisdiction(context: Context, value: str) -> str | None:
    """Resolve a jurisdiction cell, trying progressively trimmed variants of it."""
    # "Guangdong Province, China / November 29, 2016", "United States - DE"
    candidates = [value, value.split("/")[0], *value.split(" - ")]
    # "US (Delaware)"
    paren = TRAILING_PAREN.match(value)
    if paren is not None:
        candidates.extend(paren.groups())
    for cand in list(candidates):
        trimmed = JUR_SUFFIX.sub("", JUR_PREFIX.sub("", cand))
        candidates.append(trimmed)
        candidates.extend(trimmed.split(","))
    # "Connecticut captive insurance company"
    words = value.split()
    candidates.extend(" ".join(words[:n]) for n in (3, 2, 1) if len(words) > n)
    for cand in candidates:
        country = resolve_place(context, cand)
        if country is not None:
            return country
    return None


def compact_cells(row: etree._Element) -> list[Cell]:
    out: list[Cell] = []
    for td in h.xpath_elements(row, "./td|./th"):
        cell = cell_lines(td)
        if len(cell) == 0:
            continue
        # Tables split "100" and "%" (or "%(1)") into separate cells.
        prev = cell_text(out[-1]) if out else ""
        if cell_text(cell).startswith("%") and re.fullmatch(r"\d{1,3}(\.\d+)?", prev):
            out[-1] = [Line(f"{prev}%", f"{prev}%", "plain")]
            continue
        out.append(cell)
    # Numbered or bulleted lists put the enumerator in its own cell.
    while len(out) > 1 and ENUM_CELL.match(cell_text(out[0])):
        out.pop(0)
    return out


@dataclass
class LogicalRow:
    """A subsidiary row cut from a table row, with its trade and former names."""

    cells: list[str]
    marked: list[Line]


def expand_row(
    cells: list[Cell], name_idx: int
) -> tuple[list[Line], list[list[LogicalRow]]]:
    """Cut a table row into subsidiary rows at the lines of its name cell.

    Returns the dba or former-name lines that lead the name cell, which belong to
    the subsidiary of the row above, and the readings of the row to try in order.
    """
    lead: list[Line] = []
    groups: list[tuple[Line, list[Line]]] = []
    for line in cells[name_idx]:
        if line.kind == "plain":
            groups.append((line, []))
        elif groups:
            groups[-1][1].append(line)
        else:
            lead.append(line)
    joined = [cell_text(c) for c in cells]
    if len(groups) == 0:
        return lead, []
    if len(groups) == 1:
        plain, marked = groups[0]
        return lead, [
            [
                LogicalRow(
                    joined[:name_idx] + [plain.text] + joined[name_idx + 1 :], marked
                )
            ]
        ]
    readings: list[list[LogicalRow]] = []
    # Several names in one cell are separate subsidiaries only when the other
    # columns have a line for each; otherwise the name wraps across lines.
    others = [c for i, c in enumerate(cells) if i != name_idx and len(c) > 1]
    if others and all(len(c) == len(groups) for c in others):
        split: list[LogicalRow] = []
        for idx, (plain, marked) in enumerate(groups):
            row = [c[idx].raw if len(c) > 1 else cell_text(c) for c in cells]
            row[name_idx] = plain.text
            split.append(LogicalRow(row, marked))
        readings.append(split)
    readings.append([LogicalRow(joined, [])])
    return lead, readings


def detect_header(context: Context, cells: list[str]) -> dict[str, int] | None:
    columns: dict[str, int] = {}
    for idx, cell in enumerate(cells):
        # Data rows name companies and places; header rows do neither.
        if len(cell) > 80 or resolve_place(context, cell) is not None:
            return None
        if "name" not in columns and NAME_HEAD.search(cell):
            columns["name"] = idx
        elif "jur" not in columns and JUR_HEAD.search(cell):
            columns["jur"] = idx
        elif "pct" not in columns and PCT_HEAD.search(cell):
            columns["pct"] = idx
    if "name" not in columns:
        return None
    # A legal form marks a parent company line, e.g.
    # "SCI Funeral Services, LLC (Iowa LLC) Alabama subsidiary".
    if extract_org_types(cells[columns["name"]].casefold()):
        return None
    if "jur" in columns or len(cells) <= 3:
        return columns
    return None


def clean_sub_name(value: str) -> str | None:
    name = FOOTNOTE.sub("", value).strip()
    if re.search(r"[^\W\d_]", name) is None:
        return None
    return name


def split_name_place(context: Context, text: str) -> tuple[str, str, str] | None:
    """Split a cell holding both a name and its jurisdiction, rightmost first."""
    text = text.strip(" .…")
    for match in reversed(list(NAME_PLACE_SEP.finditer(text))):
        rest = text[match.end() :]
        if "(" in match.group(0):
            # Only a parenthesis closing the cell: "Zoom (Hong Kong) LTD" is a name.
            if not rest.endswith(")"):
                continue
            rest = rest[:-1]
        if "(" in rest or ")" in rest:
            continue
        phrase = JUR_PHRASE.search(rest)
        if phrase is not None:
            rest = phrase.group(1) or phrase.group(2)
        country = resolve_jurisdiction(context, rest)
        # Drop dot leaders ("Jacobs Engineering Group Inc., …………") but keep "Inc.".
        head = re.sub(r"\s*(?:\.{2}|…)[\s.…]*$", "", text[: match.start()])
        # "Sonoco New Zealand Limited, a 100%-owned foreign subsidiary"
        head = OWNED_TAIL.sub("", head)
        name = clean_sub_name(head.strip(" ,"))
        if country is not None and name is not None:
            return name, rest, country
    return None


def parse_row(
    context: Context,
    cells: list[str],
    header: dict[str, int] | None,
    width: int,
    heading: str | None,
    inline_heading: bool = False,
) -> SubsidiaryRow | None:
    if header is not None and len(cells) == width:
        name = clean_sub_name(cells[header["name"]])
        jur = cells[header["jur"]] if "jur" in header else None
        pct = PCT_CELL.match(cells[header["pct"]]) if "pct" in header else None
        if name is not None and jur is None:
            # "PNNT Alabama Holdings Inc. (Delaware)", "Sonoco Holdings, Inc., a
            # 100%-owned domestic subsidiary, incorporated in Delaware"
            split = split_name_place(context, name)
            if split is not None:
                name, jur, _ = split
            elif SUBSIDIARY_RE.search(name):
                # A description of a parent, e.g. "SCI Funeral Services, LLC
                # (Iowa LLC) Alabama subsidiary", not a subsidiary's name.
                return None
        jur = jur or heading
        country = resolve_jurisdiction(context, jur) if jur else None
        if name is not None and (jur is None or country is not None):
            return SubsidiaryRow(name, jur, country, pct.group(1) if pct else None)
    pcts = [m.group(1) for c in cells[1:] if (m := PCT_CELL.match(c))]
    pct_text = pcts[0] if pcts else None
    if len(cells) >= 2:
        # Without a matching header, the first cell is a name if another is a place.
        name = clean_sub_name(cells[0])
        for cell in cells[1:]:
            country = resolve_jurisdiction(context, cell)
            if country is not None and name is not None:
                return SubsidiaryRow(name, cell, country, pct_text)
    # "Forman Energy Corporation, a New York corporation", "Semtech EV, Inc. (California)"
    split = split_name_place(context, cells[0])
    if split is not None:
        name, jur, country = split
        return SubsidiaryRow(name, jur, country, pct_text)
    # Under a place heading ("IDAHO"), a name followed by its ownership share:
    # "Ballard Mortuary, Inc. | 100%". A heading in the same row needs no share.
    name = clean_sub_name(cells[0])
    share = (
        PCT_CELL.match(cells[1]) or PCT_BARE.match(cells[1]) if len(cells) > 1 else None
    )
    if heading is not None and name is not None and (inline_heading or share):
        share_text = share.group(1) if share else None
        return SubsidiaryRow(name, heading, resolve_place(context, heading), share_text)
    return None


def parse_ex21(context: Context, doc: etree._Element) -> list[SubsidiaryRow]:
    """Read subsidiary rows from the tables of an EX-21 document."""
    rows: list[SubsidiaryRow] = []
    header: dict[str, int] | None = None
    width = 0
    heading: str | None = None
    # The subsidiary that "dba ..." lines at the top of the next row belong to. It
    # carries over a repeated page header and single-cell notes between the two.
    last: SubsidiaryRow | None = None
    # Tables split across pages repeat or drop the header, so it carries over.
    for tr in h.xpath_elements(doc, ".//tr"):
        cells = compact_cells(tr)
        if len(cells) == 0:
            continue
        texts = [cell_text(c) for c in cells]
        found = detect_header(context, texts)
        if found is not None:
            header, width, heading = found, len(cells), None
            continue
        row_header, inline = header, False
        # A row naming only a place groups the rows below it ("IDAHO", "Germany:").
        # It must resolve as a whole, or a name like "Texas Gas" would qualify.
        if resolve_place(context, texts[0].rstrip(":")) is not None:
            heading = texts[0].rstrip(":").strip()
            last = None
            if len(cells) == 1:
                continue
            # The place leads the row and spans the rows below it:
            # "United States | Ash Grove Cement Company | 100".
            cells, row_header, inline = cells[1:], None, True
        name_idx = 0
        if row_header is not None and len(cells) == width:
            name_idx = row_header["name"]
        lead, readings = expand_row(cells, name_idx)
        # "dba ..." lines continuing the subsidiary of the row above.
        if len(lead) > 0:
            if last is not None:
                last.add_marked(lead)
            else:
                context.log.info("Trade names without a subsidiary", text=texts[0])
        if len(cells) > 1:
            last = None
        for reading in readings:
            parsed = [
                parse_row(context, lr.cells, row_header, width, heading, inline)
                for lr in reading
            ]
            if all(p is not None for p in parsed):
                for sub, lr in zip(parsed, reading):
                    if sub is not None:
                        sub.add_marked(lr.marked)
                        rows.append(sub)
                        last = sub
                break
    return rows


@dataclass
class Subsidiary:
    """A subsidiary relation of one filer, merged across all its EX-21 documents."""

    filer: str
    entity_id: str
    schema: str
    date: str
    percent: str | None
    urls: set[str] = field(default_factory=set)


def crawl_report(
    context: Context,
    pacer: Pacer,
    report: AnnualReport,
    subsidiaries: dict[tuple[str, str, str], Subsidiary],
) -> int:
    """Read the subsidiaries listed in one annual report; returns how many."""
    filer_slug = slugify(report.name, sep="")
    try:
        urls = find_ex21_urls(context, pacer, report)
    except req_exc.HTTPError as exc:
        # SEC test filers list filings that the public archive does not hold.
        if exc.response is not None and exc.response.status_code == 404:
            context.log.info("Filing not found", url=report.base_url)
        else:
            context.log.warning(
                "Cannot read filing", url=report.base_url, error=str(exc)
            )
        return 0
    except req_exc.RequestException as exc:
        # Uncached, so the next run retries this filing.
        context.log.warning("Cannot read filing", url=report.base_url, error=str(exc))
        return 0
    except (ValueError, etree.LxmlError) as exc:
        context.log.error("Cannot parse filing", url=report.base_url, error=str(exc))
        return 0
    count = 0
    for url in urls:
        try:
            doc = fetch_ex21(context, pacer, url)
        except req_exc.HTTPError as exc:
            # Filers link to exhibits they never filed.
            if exc.response is not None and exc.response.status_code == 404:
                context.log.info("EX-21 not found", url=url)
            else:
                context.log.warning("Cannot fetch EX-21", url=url, error=str(exc))
            continue
        except req_exc.RequestException as exc:
            context.log.warning("Cannot fetch EX-21", url=url, error=str(exc))
            continue
        except (ValueError, etree.LxmlError) as exc:
            context.log.error("Cannot parse EX-21", url=url, error=str(exc))
            continue
        if ANNUAL_REPORT_COVER.search(h.element_text(doc)) is not None:
            context.log.info("EX-21 link points to an annual report", url=url)
            continue
        rows = parse_ex21(context, doc)
        if len(rows) == 0:
            context.log.info("No subsidiary table in EX-21", url=url)
        for row in rows:
            if len(row.name) > 250 or not is_name(row.name):
                if PROSE.search(row.name) is not None:
                    context.log.info("Skipped prose row", text=row.name, url=url)
                elif context.lookup("ex21_skip_names", row.name) is not None:
                    context.log.info(
                        "Skipped known non-name row", text=row.name, url=url
                    )
                else:
                    context.log.warning(
                        "Rejected subsidiary name", name=row.name, url=url
                    )
                continue
            # Registrants often list themselves at the top of the exhibit.
            if slugify(row.name, sep="") == filer_slug:
                continue
            company = context.make("Company")
            company.id = sub_id = context.make_slug(
                report.cik, context.make_id(row.name, row.country)
            )
            if sub_id is None:
                raise ValueError(f"Cannot build subsidiary ID: {row!r}")
            company.add("name", row.name)
            company.add("jurisdiction", row.country)
            company.add("alias", row.aliases)
            company.add("previousName", row.previous_names)
            context.emit(company)
            count += 1
            # EX-21 lists entities the registrant controls, directly or not; a
            # stated percentage is an ownership share.
            schema = "Ownership" if row.percent is not None else "Control"
            key = (report.cik, sub_id, schema)
            sub = subsidiaries.get(key)
            if sub is None:
                sub = Subsidiary(report.cik, sub_id, schema, report.date, row.percent)
                subsidiaries[key] = sub
            if report.date >= sub.date:
                sub.date, sub.percent = report.date, row.percent or sub.percent
            sub.urls.add(url)
    return count


def emit_subsidiary(context: Context, sub: Subsidiary) -> None:
    entity = context.make(sub.schema)
    entity.id = context.make_id("ex21", sub.schema, sub.filer, sub.entity_id)
    if sub.schema == "Ownership":
        entity.add("owner", cik_id(sub.filer))
        entity.add("asset", sub.entity_id)
        entity.add("percentage", sub.percent)
    else:
        entity.add("controller", cik_id(sub.filer))
        entity.add("controlled", sub.entity_id)
    # The latest annual report listing the subsidiary, not a start of control.
    entity.add("date", sub.date)
    entity.add("sourceUrl", sorted(sub.urls))
    context.emit(entity)


def crawl_subsidiaries(context: Context, reports: list[AnnualReport]) -> None:
    """Link each filer to the subsidiaries listed in its recent annual reports."""
    pacer = Pacer()
    subsidiaries: dict[tuple[str, str, str], Subsidiary] = {}
    context.log.info("Annual reports to scan for EX-21", reports=len(reports))
    for report in reports:
        count = crawl_report(context, pacer, report, subsidiaries)
        context.log.info(
            "Subsidiaries listed",
            filer=report.name,
            accession=report.accession,
            subsidiaries=count,
        )
    for sub in subsidiaries.values():
        emit_subsidiary(context, sub)
    context.log.info("Subsidiary relations", relations=len(subsidiaries))


def crawl(context: Context) -> None:
    emitted, reports = crawl_register(context)
    crawl_insiders(context, emitted)
    crawl_subsidiaries(context, reports)
