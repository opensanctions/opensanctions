from dataclasses import dataclass

from pydantic import BaseModel

from zavod.context import Context
from zavod.extract.llm import run_typed_text_prompt
from zavod.stateful.review import SourceValue


@dataclass(frozen=True)
class Extractor[OutputT: BaseModel]:
    """An LLM extraction step: the prompt, the model it is tuned for, and the
    structure of its output.

    `version` is stored with each review as its `crawler_version`. Bump it only
    for changes that make existing reviews invalid, such as an incompatible
    change to `output_model`."""

    version: int
    model: str
    prompt: str
    output_model: type[OutputT]
    max_tokens: int = 3000

    def run(self, context: Context, source_value: SourceValue) -> OutputT:
        return run_typed_text_prompt(
            context,
            self.prompt,
            source_value.value_string,
            self.output_model,
            max_tokens=self.max_tokens,
            model=self.model,
        )
