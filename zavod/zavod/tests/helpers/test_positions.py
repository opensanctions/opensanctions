from datetime import datetime, timedelta
from unittest.mock import patch

from zavod import settings
from zavod.tests.util import make_context
from zavod.meta import Dataset
from zavod.util import LangText
from zavod.shed.trans import TranslationResult
from zavod.helpers.positions import make_position, make_occupancy, earliest_term_start


def test_make_position(testdataset1: Dataset):
    context = make_context(testdataset1)
    name = "Minister of finance"
    de = make_position(context, name=name, country="de")
    de_with_date = make_position(
        context, name=name, country="de", inception_date="2021-01-01"
    )
    uk = make_position(context, name=name, country="uk")

    assert de.id != de_with_date.id
    assert de.id != uk.id
    assert de.get("name") == uk.get("name")
    context.close()


def test_make_position_full(testdataset1: Dataset):
    context = make_context(testdataset1)
    org = context.make("Organization")
    org.id = "myorg"
    one_with_everything = make_position(
        context,
        name="boss",
        country="de",
        topics=["gov.national", "gov.executive"],
        description="desc",
        summary="sum",
        subnational_area="subnat",
        organization=org,
        inception_date="2021-01-01",
        dissolution_date="2021-01-02",
        number_of_seats="5",
        wikidata_id="Q123",
        source_url="http://example.com",
        lang="en",
    )
    assert one_with_everything.id == "Q123"
    assert one_with_everything.get("name") == ["boss"]
    assert one_with_everything.get("country") == ["de"]
    assert set(one_with_everything.get("topics")) == set(
        ["gov.national", "gov.executive"]
    )
    assert one_with_everything.get("description") == ["desc"]
    assert one_with_everything.get("summary") == ["sum"]
    assert one_with_everything.get("subnationalArea") == ["subnat"]
    assert one_with_everything.get("organization") == ["myorg"]
    assert one_with_everything.get("inceptionDate") == ["2021-01-01"]
    assert one_with_everything.get("dissolutionDate") == ["2021-01-02"]
    assert one_with_everything.get("numberOfSeats") == ["5"]
    assert one_with_everything.get("wikidataId") == ["Q123"]
    assert one_with_everything.get("sourceUrl") == ["http://example.com/"]
    context.close()


def test_make_position_translate_name(testdataset1: Dataset):
    """With translate_name, a non-English name is translated to English
    and stored as the name (original kept as original_value), while the id stays
    keyed on the untranslated name so it's stable regardless of the LLM output."""
    context = make_context(testdataset1)
    with patch(
        "zavod.shed.trans.translate_position_name",
        return_value=TranslationResult(
            texts=[LangText(text="Member of Parliament", lang="eng")],
            cache_key="cache-key",
            origin="test-model",
        ),
    ) as mock_translate:
        position = make_position(
            context,
            name="Poslanec",
            country="cz",
            lang="ces",
            translate_name=True,
        )
    mock_translate.assert_called_once()
    assert position.get("name") == ["Member of Parliament"]
    name_statement = next(s for s in position.statements if s.prop == "name")
    assert name_statement.lang == "eng"
    assert name_statement.original_value == "Poslanec"
    assert name_statement.origin == "test-model"
    # id is keyed on the original name, so it matches the untranslated position.
    untranslated = make_position(context, name="Poslanec", country="cz", lang="ces")
    assert position.id == untranslated.id
    context.close()


def test_make_position_translate_name_uses_dataset_language():
    dataset = Dataset(
        {
            "name": "cz_positions",
            "title": "Czech Positions",
            "prefix": "czp",
            "data": {
                "url": "https://example.com/",
                "format": "HTML",
                "lang": "ces",
            },
        }
    )
    context = make_context(dataset)
    with patch(
        "zavod.shed.trans.translate_position_name",
        return_value=TranslationResult(
            texts=[LangText(text="Member of Parliament", lang="eng")],
            cache_key="cache-key",
            origin="test-model",
        ),
    ) as mock_translate:
        position = make_position(
            context,
            name="Poslanec",
            country="cz",
            translate_name=True,
        )

    mock_translate.assert_called_once_with(
        context, LangText(text="Poslanec", lang="ces")
    )
    assert position.get("name") == ["Member of Parliament"]
    context.close()


def test_make_position_dataset_language_is_not_statement_override():
    dataset = Dataset(
        {
            "name": "gb_positions",
            "title": "UK Positions",
            "prefix": "gbp",
            "data": {
                "url": "https://example.com/",
                "format": "HTML",
                "lang": "eng",
            },
        }
    )
    context = make_context(dataset)
    position = make_position(
        context,
        name="Speaker",
        country="gb",
        translate_name=True,
    )

    name_statement = next(s for s in position.statements if s.prop == "name")
    assert name_statement.lang is None
    context.close()


def test_make_position_translate_fallback(testdataset1: Dataset):
    """When translation yields no English text, the original name is kept."""
    context = make_context(testdataset1)
    with patch(
        "zavod.shed.trans.translate_position_name",
        return_value=TranslationResult(texts=[], cache_key=None, origin="test-model"),
    ):
        position = make_position(
            context,
            name="Poslanec",
            country="cz",
            lang="ces",
            translate_name=True,
        )
    assert position.get("name") == ["Poslanec"]
    context.close()


def test_make_position_translate_skipped_for_english(testdataset1: Dataset):
    """Translation is skipped when the language is already English or unset."""
    context = make_context(testdataset1)
    with patch("zavod.shed.trans.translate_position_name") as mock_translate:
        eng = make_position(
            context,
            name="Speaker",
            country="gb",
            lang="eng",
            translate_name=True,
        )
        no_lang = make_position(
            context, name="Speaker", country="gb", translate_name=True
        )
    mock_translate.assert_not_called()
    assert eng.get("name") == ["Speaker"]
    assert no_lang.get("name") == ["Speaker"]
    context.close()


def test_make_occupancy(testdataset1: Dataset):
    context = make_context(testdataset1)
    pos = make_position(context, name="A position", country="ls")
    person = context.make("Person")
    person.id = "thabo"

    # all fields
    occupancy = make_occupancy(
        context,
        person=person,
        position=pos,
        no_end_implies_current=True,
        current_time=datetime(2021, 1, 3),
        start_date="2021-01-01",
        end_date="2. Jan 2021",
    )

    assert occupancy is not None
    assert occupancy.id == "osv-45f94082953295c5fe58c51dfca41103375b01bf"
    assert occupancy.get("holder") == ["thabo"]
    assert occupancy.get("post") == ["osv-40a302b7f09ea065880a3c840855681b18ead5a4"]
    assert occupancy.get("startDate") == ["2021-01-01"]
    assert occupancy.get("endDate") == ["2021-01-02"]
    assert occupancy.get("status") == ["ended"]

    # make_occupancy no longer propagates the position's country to the person.
    assert person.get("country") == []
    assert person.get("topics") == ["role.pep"]
    context.close()


def test_make_occupancy_declaration_date(testdataset1: Dataset):
    context = make_context(testdataset1)
    pos = make_position(context, name="A position", country="ls")
    person = context.make("Person")
    person.id = "thabo"

    def make(declaration_date):
        return make_occupancy(
            context,
            person=person,
            position=pos,
            no_end_implies_current=False,
            current_time=datetime(2021, 1, 3),
            declaration_date=declaration_date,
        )

    recent = make("2020-06-01")
    assert recent is not None
    assert recent.get("declarationDate") == ["2020-06-01"]
    # Status unknown is not recorded on the entity.
    assert recent.get("status") == []

    # A newer declaration keeps the same occupancy.
    newer = make("2020-12-01")
    assert newer is not None
    assert newer.id == recent.id

    # Declared longer ago than the after-office period.
    assert make("2015-06-01") is None
    context.close()


def test_make_occupancy_two_digit_year(testdataset1: Dataset):
    """The base year picks the century, but the ID keys on the date string as it was
    given, so adopting a base year does not renumber a dataset's occupancies."""
    context = make_context(testdataset1)
    pos = make_position(context, name="A position", country="ls")
    person = context.make("Person")
    person.id = "thabo"

    def make(base):
        occupancy = make_occupancy(
            context,
            person=person,
            position=pos,
            current_time=datetime(2000, 1, 3),
            start_date="16-Jul-68",
            two_digit_year_base=base,
        )
        assert occupancy is not None
        return occupancy

    based = make(1945)
    assert based.get("startDate") == ["1968-07-16"]

    # Without a base year, strptime's fixed window puts it in the next century.
    unbased = make(None)
    assert unbased.get("startDate") == ["2068-07-16"]
    assert unbased.id == based.id
    context.close()


def test_occupancy_not_same_start_end_id(testdataset1: Dataset):
    """Test that an occupancy with the same start but no end, and one with the
    same end but no start, don't end up with the same ID. This occurs in the wild
    when a source has an unknown start date, ends a term, then starts the next
    term."""
    context = make_context(testdataset1)
    pos = make_position(context, name="A position", country="ls")
    person = context.make("Person")
    person.id = "thabo"

    def make(implies, start, end):
        return make_occupancy(
            context,
            person,
            pos,
            no_end_implies_current=implies,
            current_time=datetime(2021, 1, 1),
            start_date=start,
            end_date=end,
        )

    current_no_end = make(True, "2020-01-01", None)
    assert current_no_end is not None
    assert current_no_end.get("status") == ["current"]

    ended_no_start = make(True, None, "2020-01-01")
    assert ended_no_start is not None
    assert ended_no_start.get("status") == ["ended"]

    assert ended_no_start.id != current_no_end.id
    context.close()


def test_occupancy_dataset_coverage():
    # If coverage end is in the future, we trust the future end date
    dataset1 = Dataset(
        {
            "name": "dataset1",
            "title": "Dataset 1",
            "coverage": {"end": "2021-01-04"},
            "prefix": "dataset1",
        },
    )
    context1 = make_context(dataset1)
    pos = make_position(context1, name="A position", country="ls")
    person = context1.make("Person")
    person.id = "thabo"

    occupancy1 = make_occupancy(
        context1,
        person=person,
        position=pos,
        current_time=datetime(2021, 1, 3),
        start_date="2021-01-01",
        end_date="2021-01-05",
    )
    assert occupancy1 is not None
    assert occupancy1.get("status") == ["current"]

    # If coverage end date has passed, we don't trust the future end date
    dataset2 = Dataset(
        {
            "name": "dataset2",
            "title": "Dataset 2",
            "coverage": {"end": "2021-01-02"},
            "prefix": "dataset2",
        },
    )
    context2 = make_context(dataset2)
    pos2 = make_position(context2, name="A position", country="ls")
    person2 = context2.make("Person")
    person2.id = "thabo"

    # all fields
    occupancy2 = make_occupancy(
        context2,
        person=person2,
        position=pos2,
        current_time=datetime(2021, 1, 3),
        start_date="2021-01-01",
        end_date="2021-01-05",
    )
    assert occupancy2 is not None
    assert occupancy2.get("endDate") == ["2021-01-05"]
    context1.close()
    context2.close()


def test_earliest_term_start():
    def _years_ago(years):
        return (settings.RUN_TIME - timedelta(days=365 * years)).date().isoformat()

    # For national positions, the earliest term start should be 20 years + after-office threshold ago
    topics = ["gov.national"]
    assert earliest_term_start(topics) < _years_ago(1)
    assert earliest_term_start(topics) < _years_ago(10)
    assert earliest_term_start(topics) > _years_ago(50)

    # For subnational positions, the earliest term start should be 20 years + after-office threshold ago
    topics = ["gov.state"]
    assert earliest_term_start(topics) < _years_ago(1)
    assert earliest_term_start(topics) < _years_ago(10)
    assert earliest_term_start(topics) > _years_ago(16)
