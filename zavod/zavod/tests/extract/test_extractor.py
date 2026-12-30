from unittest.mock import MagicMock, patch

from pydantic import BaseModel

from zavod.context import Context
from zavod.extract.extractor import Extractor
from zavod.stateful.review import TextSourceValue


class Names(BaseModel):
    names: list[str]


EXTRACTOR = Extractor(
    version=2,
    model="openai:test-model",
    prompt="Extract the names.",
    output_model=Names,
    max_tokens=100,
)


@patch("zavod.extract.extractor.run_typed_text_prompt")
def test_extractor_run(run_typed_text_prompt: MagicMock, vcontext: Context) -> None:
    run_typed_text_prompt.return_value = Names(names=["Jane Doe"])
    source_value = TextSourceValue(key_parts="k", label="Text", text="Jane Doe")

    result = EXTRACTOR.run(vcontext, source_value)

    assert result == Names(names=["Jane Doe"])
    run_typed_text_prompt.assert_called_once_with(
        vcontext,
        "Extract the names.",
        "Jane Doe",
        Names,
        max_tokens=100,
        model="openai:test-model",
    )
