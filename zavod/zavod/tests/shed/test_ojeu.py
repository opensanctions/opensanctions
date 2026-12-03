import json
from datetime import date
from pathlib import Path

import pytest
import requests
from click.testing import CliRunner

from zavod.shed.ojeu import cellar, celex

FIXTURES = Path(__file__).parent / "fixtures" / "ojeu"


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("32026R1708", "32026R1708"),
        ("celex:32026r1708", "32026R1708"),
        (
            "https://eur-lex.europa.eu/legal-content/EN/TXT/?uri=CELEX%3A32026R1708",
            "32026R1708",
        ),
        ("http://data.europa.eu/eli/reg_impl/2026/1708/oj", "32026R1708"),
        (
            "https://eur-lex.europa.eu/eli/reg/2014/833/2024-06-25",
            "02014R0833-20240625",
        ),
    ],
)
def test_normalize_celex(value: str, expected: str) -> None:
    assert celex.normalize(value) == expected


def test_normalize_celex_rejects_unknown_values() -> None:
    with pytest.raises(ValueError, match="Invalid or unsupported"):
        celex.normalize("not-a-celex")
    with pytest.raises(ValueError, match="does not contain"):
        celex.normalize("https://example.com/no-identifier")


def test_parse_act_results() -> None:
    result = json.loads((FIXTURES / "act.json").read_text())
    act = cellar.parse_act_results("32026R1708", result)

    assert act.celex == "32026R1708"
    assert act.resource_type == "REG_IMPL"
    assert act.amends == ("32024R1485",)
    assert act.based_on == ("12012E/TXT", "32024R1485")
    assert act.latest_consolidated == "02024R1485-20260713"
    assert act.publication_date == "2026-07-14"
    assert act.entry_into_force == ("2026-07-14", "2026-08-01")
    assert act.to_dict()["entry_into_force"] == ["2026-07-14", "2026-08-01"]
    assert act.to_dict()["eli_url"].endswith("/eli/reg_impl/2026/1708/oj")
    assert act.request.data == cellar.build_act_query("32026R1708")


def test_framework_results_include_own_consolidated_family() -> None:
    result = json.loads((FIXTURES / "framework.json").read_text())
    act = cellar.parse_act_results("32024R1485", result)

    assert act.celex == "32024R1485"
    assert act.resource_type == "REG"
    assert act.amends == ()
    assert act.consolidated == (
        "02024R1485-20260701",
        "02024R1485-20260713",
    )
    assert act.latest_consolidated == "02024R1485-20260713"
    # Pre-2023 acts only carry the date of the OJ issue they appeared in.
    assert act.publication_date == "2024-05-29"
    assert act.entry_into_force == ("2024-05-30",)
    query = cellar.build_act_query("32024R1485").decode("utf-8")
    assert "act_consolidated_based_on_resource_legal ?work" in query
    assert "act_consolidated_based_on_resource_legal ?framework" in query
    assert "STRSTARTS" not in query


def test_parse_act_results_aggregates_union_rows() -> None:
    # The act query binds one variable per row; values are collected per key.
    def row(key: str, value: str) -> dict[str, dict[str, str]]:
        return {key: {"type": "literal", "value": value}}

    bindings = [
        row("doc_date", "2019-07-08"),
        row("oj_pub_date", "2019-07-09"),
        row("eif_date", "2019-07-10"),
        row(
            "type", "http://publications.europa.eu/resource/authority/resource-type/REG"
        ),
        row("title", "Commission Regulation (EU) 2019/1163"),
        row("amends_celex", "32014R0269"),
        row("amends_celex", "32011R0753"),
        row("cons_celex", "02014R0269-20190715"),
        row("cons_celex", "02011R0753-20190715"),
        row("cons_celex", "02014R0269-20190715"),
    ]
    act = cellar.parse_act_results("32019R1163", {"results": {"bindings": bindings}})

    assert act.document_date == "2019-07-08"
    assert act.publication_date == "2019-07-09"
    assert act.entry_into_force == ("2019-07-10",)
    assert act.resource_type == "REG"
    assert act.amends == ("32011R0753", "32014R0269")
    assert act.based_on == ()
    assert act.consolidated == ("02011R0753-20190715", "02014R0269-20190715")


def test_build_and_parse_related_acts_query() -> None:
    query = cellar.build_related_acts_query(
        ["32024R1485", "32024R1485"],
        date(2025, 1, 1),
        date(2026, 7, 31),
    ).decode("utf-8")
    assert query.count('"32024R1485"^^xsd:string') == 1
    assert '?doc_date >= "2025-01-01"^^xsd:date' in query
    assert '?doc_date <= "2026-07-31"^^xsd:date' in query
    assert "resource_legal_amends_resource_legal" in query
    assert "resource_legal_based_on_resource_legal" in query
    assert (
        "PREFIX rt: <http://publications.europa.eu/resource/authority/resource-type/>"
        in query
    )
    assert "FILTER (?type IN (rt:DEC, rt:DEC_IMPL, rt:REG, rt:REG_IMPL))" in query

    result = json.loads((FIXTURES / "related.json").read_text())
    related = cellar.parse_related_act_results(result)
    assert [item.celex for item in related] == [
        "32025R1980",
        "32026R1708",
        "32026R1708",
    ]
    assert [item.relation for item in related] == ["amends", "amends", "based_on"]
    assert related[0].title is None
    assert related[1].resource_type == "REG_IMPL"


def test_build_and_parse_consolidations_query() -> None:
    query = cellar.build_consolidations_query(
        ["32014R0833", "32024R1485", "32014R0833"]
    ).decode("utf-8")
    assert query.count('"32014R0833"^^xsd:string') == 1
    assert '"32024R1485"^^xsd:string' in query
    assert "act_consolidated_based_on_resource_legal ?framework" in query
    assert "STRSTARTS" not in query

    result = json.loads((FIXTURES / "consolidations.json").read_text())
    consolidations = cellar.parse_consolidations_results(result)
    # Grouped by framework, deduplicated and sorted, so max() is the newest.
    assert consolidations["32014R0833"] == (
        "02014R0833-20240625",
        "02014R0833-20260717",
    )
    assert max(consolidations["32024R1485"]) == "02024R1485-20260713"
    # A framework CELLAR said nothing about is absent, not empty.
    assert "32016R0044" not in consolidations


def test_consolidations_query_rejects_empty_frameworks() -> None:
    with pytest.raises(ValueError, match="At least one"):
        cellar.build_consolidations_query([])


def test_cellar_client_queries_consolidations(requests_mock) -> None:
    result = json.loads((FIXTURES / "consolidations.json").read_text())
    requests_mock.post(cellar.SPARQL_ENDPOINT, json=result)
    client = cellar.CellarClient(requests.Session())

    consolidations = client.query_consolidations(["32014R0833", "32024R1485"])

    assert set(consolidations) == {"32014R0833", "32024R1485"}
    assert b'"32014R0833"^^xsd:string' in requests_mock.last_request.body


def test_related_acts_query_rejects_invalid_bounds() -> None:
    with pytest.raises(ValueError, match="date_to"):
        cellar.build_related_acts_query(
            "32024R1485", date(2026, 1, 2), date(2026, 1, 1)
        )
    with pytest.raises(ValueError, match="At least one"):
        cellar.build_related_acts_query([], date(2026, 1, 1))
    with pytest.raises(ValueError, match="resource type"):
        cellar.build_related_acts_query(
            "32024R1485", date(2026, 1, 1), resource_types=[]
        )


def test_cellar_client_queries_related_acts(requests_mock) -> None:
    result = json.loads((FIXTURES / "related.json").read_text())
    requests_mock.post(cellar.SPARQL_ENDPOINT, json=result)
    client = cellar.CellarClient(requests.Session())

    related = client.query_related_acts("32024R1485", date(2025, 1, 1))

    assert len(related) == 3
    assert related[-1].framework_celex == "32024R1485"
    assert b'"32024R1485"^^xsd:string' in requests_mock.last_request.body


def test_cellar_client_fetches_expression(requests_mock) -> None:
    content = (FIXTURES / "expression.xhtml").read_bytes()
    requests_mock.get(
        cellar.cellar_url("32026R1708"),
        content=content,
        headers={"Content-Type": "application/xhtml+xml; charset=utf-8"},
    )

    client = cellar.CellarClient(requests.Session())
    expression = client.fetch_expression("32026R1708")

    assert expression.content == content
    assert expression.media_type == "application/xhtml+xml"
    assert expression.to_dict()["bytes"] == len(content)
    assert len(expression.sha256) == 64
    assert requests_mock.last_request.headers["Accept-Language"] == "eng"


def test_cellar_client_caches_metadata_and_exact_expression_bytes(
    requests_mock,
) -> None:
    result = json.loads((FIXTURES / "act.json").read_text())
    content = (FIXTURES / "expression.xhtml").read_bytes()

    class FakeCache:
        values: dict[str, str] = {}

        def get(self, key: str, max_age: int | None = None) -> str | None:
            return self.values.get(key)

        def set(self, key: str, value: str | None) -> None:
            assert value is not None
            self.values[key] = value

        def delete(self, key: str) -> None:
            self.values.pop(key, None)

    requests_mock.post(cellar.SPARQL_ENDPOINT, json=result)
    requests_mock.get(
        cellar.cellar_url("32026R1708"),
        content=content,
        headers={"Content-Type": "application/xhtml+xml; charset=utf-8"},
    )
    client = cellar.CellarClient(requests.Session(), FakeCache())
    act = client.query_act("32026R1708")
    expression = client.fetch_expression("32026R1708")
    cached_act = client.query_act("32026R1708")
    cached_expression = client.fetch_expression("32026R1708")

    assert act.latest_consolidated == "02024R1485-20260713"
    assert cached_act == act
    assert expression.content == content
    assert cached_expression == expression
    assert requests_mock.call_count == 2


def test_expression_cache_varies_by_content_negotiation(requests_mock) -> None:
    requests_mock.get(
        cellar.cellar_url("32026R1708"),
        [
            {"content": b"english"},
            {"content": b"french"},
        ],
    )

    class FakeCache:
        values: dict[str, str] = {}

        def get(self, key: str, max_age: int | None = None) -> str | None:
            return self.values.get(key)

        def set(self, key: str, value: str | None) -> None:
            assert value is not None
            self.values[key] = value

        def delete(self, key: str) -> None:
            self.values.pop(key, None)

    client = cellar.CellarClient(requests.Session(), FakeCache())
    assert client.fetch_expression("32026R1708", language="ENG").content == b"english"
    assert client.fetch_expression("32026R1708", language="FRA").content == b"french"
    assert client.fetch_expression("32026R1708", language="ENG").content == b"english"
    assert requests_mock.call_count == 2


def test_cli_prints_stable_json_and_saves_expression(
    requests_mock, tmp_path: Path
) -> None:
    result = json.loads((FIXTURES / "act.json").read_text())
    content = (FIXTURES / "expression.xhtml").read_bytes()
    requests_mock.post(cellar.SPARQL_ENDPOINT, json=result)
    requests_mock.get(
        cellar.cellar_url("32026R1708"),
        content=content,
        headers={"Content-Type": "application/xhtml+xml"},
    )
    output_path = tmp_path / "act.xhtml"

    result = CliRunner().invoke(
        celex.cli, ["32026R1708", "--save-expression", str(output_path)]
    )
    assert result.exit_code == 0, result.output
    output = result.output
    parsed = json.loads(output)
    assert parsed["celex"] == "32026R1708"
    assert parsed["expression"]["saved_to"] == str(output_path)
    assert output_path.read_bytes() == content
    assert (
        output
        == json.dumps(parsed, indent=2, sort_keys=True, ensure_ascii=False) + "\n"
    )


def test_celex_cli_includes_related_acts(requests_mock) -> None:
    act = json.loads((FIXTURES / "framework.json").read_text())
    related = json.loads((FIXTURES / "related.json").read_text())
    requests_mock.post(cellar.SPARQL_ENDPOINT, [{"json": act}, {"json": related}])

    result = CliRunner().invoke(
        celex.cli,
        [
            "32024R1485",
            "--metadata-only",
            "--related-since",
            "2025-01-01",
            "--related-until",
            "2026-07-31",
        ],
    )

    assert result.exit_code == 0, result.output
    output = json.loads(result.output)
    assert len(output["related_acts"]) == 3
    assert output["related_acts"][0]["celex"] == "32025R1980"


def test_cellar_cli_writes_expression(
    requests_mock,
    tmp_path: Path,
) -> None:
    content = (FIXTURES / "expression.xhtml").read_bytes()
    requests_mock.get(
        cellar.cellar_url("32026R1708"),
        content=content,
        headers={"Content-Type": "application/xhtml+xml"},
    )
    output_path = tmp_path / "act.xhtml"

    result = CliRunner().invoke(
        cellar.cli, ["32026R1708", "--output", str(output_path)]
    )
    assert result.exit_code == 0, result.output
    assert output_path.read_bytes() == content


def test_cellar_cli_extracts_body_with_tables(
    requests_mock,
    tmp_path: Path,
) -> None:
    content = (FIXTURES / "expression.xhtml").read_bytes()
    requests_mock.get(
        cellar.cellar_url("32026R1708"),
        content=content,
        headers={"Content-Type": "application/xhtml+xml"},
    )
    output_path = tmp_path / "act-body.html"

    result = CliRunner().invoke(
        cellar.cli,
        ["32026R1708", "--body-only", "--output", str(output_path)],
    )
    assert result.exit_code == 0, result.output
    body = output_path.read_text()
    assert body.startswith("<body>")
    assert "<table>" in body
    assert "Example Entity" in body
    assert "<head>" not in body


def test_expression_preserves_request() -> None:
    content = (FIXTURES / "expression.xhtml").read_bytes()
    url = cellar.cellar_url("32026R1708")
    expression = cellar.Expression(
        celex="32026R1708",
        language="ENG",
        media_type="application/xhtml+xml",
        request_url=url,
        final_url=url,
        content=content,
    )

    assert expression.request == cellar.expression_request("32026R1708")


def test_http_errors_are_not_hidden(requests_mock) -> None:
    requests_mock.post(cellar.SPARQL_ENDPOINT, status_code=503)
    with pytest.raises(requests.HTTPError):
        cellar.CellarClient(requests.Session()).query_act("32026R1708")


def test_cellar_url_encodes_corrigendum_celex() -> None:
    url = cellar.cellar_url("32017R1568R(01)")
    assert url.endswith("/celex/32017R1568R%2801%29")


def test_build_and_parse_corrigenda_query() -> None:
    query = cellar.build_corrigenda_query(["32017R1568", "32016R0466"]).decode()
    assert '"32016R0466"^^xsd:string "32017R1568"^^xsd:string' in query
    assert "resource_legal_corrects_resource_legal" in query
    result = {
        "results": {
            "bindings": [
                {
                    "celex": {"value": "32017R1568R(01)"},
                    "framework_celex": {"value": "32017R1568"},
                    "relation": {"value": "corrects"},
                    "doc_date": {"value": "2017-09-29"},
                    "type": {
                        "value": "http://publications.europa.eu/resource/authority/resource-type/CORRIGENDUM"
                    },
                }
            ]
        }
    }
    (act,) = cellar.parse_related_act_results(result)
    assert act.celex == "32017R1568R(01)"
    assert act.framework_celex == "32017R1568"
    assert act.relation == "corrects"
    assert act.resource_type == "CORRIGENDUM"


def test_query_corrigenda_batches_large_target_sets(requests_mock) -> None:
    def binding(celex: str) -> dict[str, dict[str, str]]:
        return {
            "celex": {"value": f"{celex}R(01)"},
            "framework_celex": {"value": celex},
            "relation": {"value": "corrects"},
            "doc_date": {"value": f"2020-01-{celex[-2:]}"},
            "type": {
                "value": "http://publications.europa.eu/resource/authority/resource-type/CORRIGENDUM"
            },
        }

    responses = [
        {"json": {"results": {"bindings": [binding("32019R0102")]}}},
        {"json": {"results": {"bindings": [binding("32019R0101")]}}},
    ]
    requests_mock.post(cellar.SPARQL_ENDPOINT, responses)
    client = cellar.CellarClient(requests.Session())
    targets = [f"32019R{n:04d}" for n in range(1, cellar.CORRIGENDA_BATCH + 2)]

    found = client.query_corrigenda(targets)

    assert requests_mock.call_count == 2
    first, second = (r.body for r in requests_mock.request_history)
    assert b'"32019R0001"^^xsd:string' in first
    assert b'"32019R0201"^^xsd:string' in second
    assert b'"32019R0201"^^xsd:string' not in first
    assert [act.celex for act in found] == ["32019R0101R(01)", "32019R0102R(01)"]


def _judgment_binding(
    celex: str,
    annulled: str,
    framework: str = "32014R0269",
    doc_date: str | None = "2024-04-10",
    procedure: str | None = "ACTION_ANNU",
) -> dict[str, dict[str, str]]:
    binding = {
        "celex": {"value": celex},
        "framework_celex": {"value": framework},
        "annulled_celex": {"value": annulled},
    }
    if doc_date is not None:
        binding["doc_date"] = {"value": doc_date}
    if procedure is not None:
        binding["procedure"] = {
            "value": f"http://publications.europa.eu/resource/authority/procjur/{procedure}"
        }
    return binding


def test_build_judgments_query() -> None:
    query = cellar.build_judgments_query(
        ["32014R0269", "32014R0208", "32014R0269"]
    ).decode("utf-8")
    assert query.count('"32014R0269"^^xsd:string') == 1
    assert '"32014R0208"^^xsd:string' in query
    assert "case-law_amends_resource_legal" in query
    # The framework itself is matched by CELEX, not by a BIND that runs before
    # ?framework is bound.
    assert "?annulled cdm:resource_legal_id_celex ?framework_celex" in query
    assert "BIND" not in query
    # Decisions are reached only through CELEX type D, not every legal basis.
    assert query.count('"^3[0-9]{4}D"') == 2
    assert 'STRSTARTS(?celex, "6")' in query
    with pytest.raises(ValueError, match="At least one"):
        cellar.build_judgments_query([])


def test_parse_judgments_results_groups_by_judgment_and_framework() -> None:
    result = {
        "results": {
            "bindings": [
                _judgment_binding("62022TJ0301", "32022R1529"),
                _judgment_binding("62022TJ0301", "32022R0336"),
                _judgment_binding("62022TJ0301", "32022R0336", procedure="ACTION_DAM"),
                _judgment_binding(
                    "62014TJ0316(01)",
                    "32014R0790",
                    framework="32001R2580",
                    doc_date="2022-11-30",
                    procedure="JUDG_REF_BACK",
                ),
                _judgment_binding(
                    "62014TO0494(01)",
                    "32014R0381",
                    framework="32014R0208",
                    doc_date=None,
                    procedure=None,
                ),
            ]
        }
    }
    judgments = cellar.parse_judgments_results(result)

    assert [j.celex for j in judgments] == [
        "62014TO0494(01)",
        "62014TJ0316(01)",
        "62022TJ0301",
    ]
    undated, referral, aven = judgments
    assert undated.document_date is None
    assert undated.procedures == ()
    assert referral.framework_celex == "32001R2580"
    assert aven.annulled == ("32022R0336", "32022R1529")
    assert aven.procedures == ("ACTION_ANNU", "ACTION_DAM")
    assert aven.to_dict()["eur_lex_url"].endswith("CELEX:62022TJ0301")


def test_parse_judgments_results_rejects_bad_bindings() -> None:
    with pytest.raises(ValueError, match="Invalid CELLAR"):
        cellar.parse_judgments_results({})
    with pytest.raises(ValueError, match="Invalid judgment binding"):
        cellar.parse_judgments_results(
            {"results": {"bindings": [{"celex": {"value": "62022TJ0301"}}]}}
        )
    with pytest.raises(ValueError, match="Not a case-law"):
        cellar.parse_judgments_results(
            {"results": {"bindings": [_judgment_binding("32022R0336", "32022R0336")]}}
        )
    with pytest.raises(ValueError, match="Several document dates"):
        cellar.parse_judgments_results(
            {
                "results": {
                    "bindings": [
                        _judgment_binding("62022TJ0301", "32022R0336"),
                        _judgment_binding(
                            "62022TJ0301", "32022R1529", doc_date="2024-04-11"
                        ),
                    ]
                }
            }
        )


def test_cellar_client_queries_judgments(requests_mock) -> None:
    result = {"results": {"bindings": [_judgment_binding("62022TJ0301", "32022R0336")]}}
    requests_mock.post(cellar.SPARQL_ENDPOINT, json=result)
    client = cellar.CellarClient(requests.Session())

    (judgment,) = client.query_judgments("32014R0269")

    assert judgment.celex == "62022TJ0301"
    assert b'"32014R0269"^^xsd:string' in requests_mock.last_request.body
