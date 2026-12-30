from typing import Literal

from pydantic import BaseModel, Field
from zavod.extract.extractor import Extractor

Schema = Literal[
    "Person", "Organization", "Company", "LegalEntity", "Vessel", "Airplane"
]

schema_field = Field(
    description=(
        "- 'Person', if the name refers to an individual human."
        "- 'Vessel', if the name refers to a ship or vessel."
        "- 'Airplane', if the name refers to an aircraft."
        "- 'Company', for entities with a clear legal form (e.g., Inc, LLC, SA de CV)."
        "- 'Organization', for groups like terrorist groups, cartels or government bodies."
        "- 'LegalEntity', when it is unclear if the entity is a person, company or organization."
        "NEVER invent new schema labels."
    )
)


class Designee(BaseModel):
    entity_schema: Schema = schema_field
    name: str
    aliases: list[str] = []
    nationality: list[str] = []
    imo: list[str] = []
    country: list[str] = []
    related_url: list[str] = []


class Designees(BaseModel):
    designees: list[Designee]


PROMPT = f"""
<task>
Extract sanctions designees, linked entities, vessels and aircraft from this OFAC press release.
</task>

<strict_requirements>
- NEVER infer, assume, or generate values not directly stated in the source text
- Extract ONLY information explicitly written in the article
- If data is not provided for a field, leave it empty
- Do not create or modify URLs
- Do not invent any country information
</strict_requirements>

<exclusions>
EXCLUDE from extraction:
- US Treasury officials (e.g., Secretary, Under Secretary)
- US federal government entities (e.g., Department of Treasury, SEC, OFAC itself)
</exclusions>

<entity_classification>
When determining entity_schema:
- Available options: {schema_field.description}
</entity_classification>

<name_references>
IMPORTANT: When an entity is introduced with their full name and then referred to by a shortened
version throughout the text, the shortened version is NOT an alias—it's simply a narrative reference.

Example: If the text introduces "Sadiq Abbas Habib Sayyed" and then refers to him as "Sayyed"
throughout, "Sayyed" is just a reference, not an alias.
</name_references>

<extraction_fields>
For each entity found, extract these fields:

1. **name**: The exact and full legal name as written in the article.
    - If the name is followed by an acronym or reference in brackets, DO NOT include this in the name.

2. **entity_schema**: Select from available schema types: {schema_field.description}

3. **aliases**: Alternative names or business names ONLY if they meet ALL these criteria:
   - Must be explicitly marked with alias indicators: "also known as", "a.k.a.", "aka", "formerly
     known as", "fka", "doing business as", "d/b/a", or similar explicit markers
   - Must represent a genuinely different name, not just a shortened reference
   - Extract ONLY the alternative name itself, not the indicator phrase

   NEVER extract as aliases:
   - Parenthetical abbreviations or shortened forms of the main name
     Example: "Sadiq Abbas Habib Sayyed (Sayyed)" → "Sayyed" is NOT an alias
   - Subsequent narrative references using partial names
     Example: After introducing "John Smith", later references to "Smith" are NOT aliases
   - Company names without legal suffixes when the full name includes them
     Example: "Acme Corporation" referred to as "Acme" is NOT an alias
   - Pronouns or descriptive references ("the defendant", "the company", etc.)

   Valid alias example:
   - "KS International Traders (a.k.a. 'KS Pharmacy')" → "KS Pharmacy" IS an alias

4. **nationality**: For individuals ONLY - their stated nationality
   - Leave empty if not explicitly mentioned or if entity is not a Person

5. **imo**: International Maritime Organization number
   - For vessels ONLY when explicitly stated

6. **country**: Countries mentioned as:
   - Residence location
   - Registration location
   - Operation location
   - MUST be explicitly stated, not inferred

7. **related_url**: URLs specifically associated with the entity
   - Link each URL only to its associated entity
   - Leave empty if no URL is provided
   - Do not modify or invent URLs
</extraction_fields>
"""

DESIGNEES_EXTRACTOR = Extractor(
    version=1,
    model="openai:gpt-6.1-sol",
    prompt=PROMPT,
    output_model=Designees,
    # The largest press releases name several hundred designees: jy0677 needs
    # about 14,000 completion tokens.
    max_tokens=32768,
)
