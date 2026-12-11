from collections import defaultdict
from dataclasses import dataclass
import re
from typing import cast

from followthemoney.util import join_text
from normality import squash_spaces
from pydantic import JsonValue
from rigour.names import contains_split_phrase, remove_person_prefixes
from rigour.text import is_nullword
from rigour.text.scripts import is_dense_script, text_scripts

from zavod import settings
from zavod.constants import ORIGIN_INFERRED
from zavod.context import Context
from zavod.entity import Entity
from zavod.meta.names import CleaningSpec, NamesSpec
from zavod.extract.names.clean import (
    LLM_MODEL_VERSION,
    LangNames,
    SourceNames,
    Names,
    LangText,
)

# alias clean_names so that it could be imported from here
from zavod.extract.names.clean import clean_names as clean_names
from zavod.stateful.review import (
    JSONSourceValue,
    Review,
    assert_all_accepted,
    review_extraction,
)

# The crawler_version of every names review. Bump it only when accepted names
# reviews no longer fit, e.g. after an incompatible change to the Names model.
# A bump creates a new review for every names key in every dataset.
NAMES_REVIEW_VERSION = 1

REGEX_AND = re.compile(r"(\band\b|&|\+)", re.I)
REGEX_LNAME_FNAME = re.compile(r"^\w+, \w+$", re.I)
REGEX_CLEAN_COMMA = re.compile(
    r", \b(LLC|L\.L\.C|Inc|Jr|INC|LLLP|L\.P|LP|Sr|III|II|IV|S\.A|LTD|USA INC|\(?A/K/A|\(?N\.K\.A|\(?N/K/A|\(?F\.K\.A|formerly known as|INCORPORATED)\b",  # noqa
    re.I,
)
REGEX_SPACES = re.compile(r"\s+")


def _title_terms(terms: list[str]) -> list[str]:
    terms_ = [REGEX_SPACES.sub(" ", term) for term in terms]
    return sorted([term for term in terms_ if term.strip()], key=len, reverse=True)


def _is_self_delimiting_script(char: str) -> bool:
    """Whether a title term ending (prefix) or starting (suffix) with this
    character can match without whitespace between it and the name."""
    if not char.isalnum():
        return True
    # Thai, Lao, Khmer and Myanmar don't separate words with spaces, so a
    # title runs straight into the name, e.g. Thai นายสมชาย.
    return bool(text_scripts(char) & {"Thai", "Lao", "Khmer", "Myanmar"})


def _strip_title_prefixes(name: str, terms: list[str]) -> str:
    terms_ = _title_terms(terms)
    while True:
        for term in terms_:
            if not name.lower().startswith(term.lower()):
                continue
            remainder = name[len(term) :]
            # A term ending in punctuation ("Hon.", "(Dr.)", "Dato' ") delimits
            # itself. A bare word term ("Hon") must be followed by whitespace or
            # the end of the name, so it cannot eat into names like "Honorata".
            if not _is_self_delimiting_script(term[-1]) and not (
                len(remainder) == 0 or remainder[0].isspace()
            ):
                continue
            name = remainder.lstrip()
            break
        else:
            return name


def _strip_title_suffixes(name: str, terms: list[str]) -> str:
    terms_ = _title_terms(terms)
    while True:
        for term in terms_:
            if not name.lower().endswith(term.lower()):
                continue
            remainder = name[: -len(term)]
            # A term starting with punctuation (", MP", " (MP)") delimits
            # itself. A bare word term ("MP") must be preceded by whitespace or
            # the start of the name, so it cannot eat into names like "Kamp".
            if not _is_self_delimiting_script(term[0]) and not (
                len(remainder) == 0 or remainder[-1].isspace()
            ):
                continue
            name = remainder.rstrip()
            break
        else:
            return name


def strip_name_titles(context: Context, name: str | None) -> str | None:
    """Strip configured title affixes from a source name.

    Use when a dataset stores honorific prefixes or post-nominals as part of a
    name and declares those terms under `names.prefixes_strip` or
    `names.suffixes_strip`. Configure the exact affixes used by the source, such
    as `"Dr."`, `"(Dr.)"`, or `", CS"`, rather than relying on punctuation
    variants. When storing the result directly, preserve provenance by passing
    the raw titled value as `original_value` if it differs from the cleaned name.

    A term is only stripped at a word boundary: terms delimited by their own
    punctuation (`"Hon."`, `"(Dr.)"`) match directly, while bare word terms
    (`"Hon"`) must be followed (prefixes) or preceded (suffixes) by whitespace,
    so they never truncate names like "Honorata". Terms in Thai, Lao, Khmer and
    Myanmar script match without whitespace, because these scripts don't
    separate words with spaces. If stripping consumes the
    entire name, a warning is emitted and `None` is returned so the affected
    record surfaces in the issue log instead of silently losing its name.
    """
    if name is None:
        return None

    name = squash_spaces(name)
    stripped = _strip_title_prefixes(name, context.dataset.names.prefixes_strip)
    stripped = _strip_title_suffixes(stripped, context.dataset.names.suffixes_strip)
    if len(stripped) == 0 and len(name) > 0:
        context.log.warning("Name consists only of title affixes", name=name)
        return None
    return stripped


def make_name(
    full: str | None = None,
    name1: str | None = None,
    first_name: str | None = None,
    given_name: str | None = None,
    name2: str | None = None,
    second_name: str | None = None,
    middle_name: str | None = None,
    name3: str | None = None,
    patronymic: str | None = None,
    matronymic: str | None = None,
    name4: str | None = None,
    name5: str | None = None,
    tail_name: str | None = None,
    last_name: str | None = None,
    prefix: str | None = None,
    suffix: str | None = None,
) -> str | None:
    """Provides a standardised way of assembling the components of a human name.
    This does a whole lot of cultural ignorance work, so YMMV.

    Args:
        full: The full name if available (this will otherwise be generated).
        name1: The first name if numeric parts are used.
        first_name: The first name.
        given_name: The given name (also first name).
        name2: The second name if numeric parts are used.
        second_name: The second name.
        middle_name: The middle name.
        name3: The third name if numeric parts are used.
        patronymic: The patronymic (father-derived) name.
        matronymic: The matronymic (mother-derived) name.
        name4: The fourth name if numeric parts are used.
        name5: The fifth name if numeric parts are used.
        tail_name: A secondary last name.
        last_name: The last/family name name.
        prefix: A prefix to the name (e.g. "Mr").
        suffix: A suffix to the name (e.g. "Jr").

    Returns:
        The full name.
    """
    if full is not None:
        full = squash_spaces(full)
        if len(full) > 0:
            return full
    return join_text(
        prefix,
        name1,
        first_name,
        given_name,
        name2,
        second_name,
        middle_name,
        name3,
        patronymic,
        matronymic,
        name4,
        name5,
        tail_name,
        last_name,
        suffix,
    )


def set_name_part(
    entity: Entity,
    prop: str,
    value: str | None,
    quiet: bool,
    lang: str | None,
    origin: str | None,
) -> None:
    if value is None:
        return
    prop_ = entity.schema.get(prop)
    if prop_ is None:
        if quiet:
            return
        raise TypeError(f"Invalid prop: {prop} [value: {value!r}]")
    entity.add(prop_, value, lang=lang, origin=origin)


def apply_name(
    entity: Entity,
    full: str | None = None,
    name1: str | None = None,
    first_name: str | None = None,
    given_name: str | None = None,
    name2: str | None = None,
    second_name: str | None = None,
    middle_name: str | None = None,
    name3: str | None = None,
    patronymic: str | None = None,
    matronymic: str | None = None,
    name4: str | None = None,
    name5: str | None = None,
    tail_name: str | None = None,
    last_name: str | None = None,
    maiden_name: str | None = None,
    prefix: str | None = None,
    suffix: str | None = None,
    alias: bool = False,
    name_prop: str = "name",
    is_weak: bool = False,
    quiet: bool = False,
    lang: str | None = None,
    origin: str | None = None,
) -> None:
    """A standardised way to set a name for a person or other entity, which handles
    normalising the categories of names found in source data to the correct properties
    (e.g. "family name" becomes "lastName").

    Args:
        entity: The entity to set the name on.
        full: The full name if available (this will otherwise be generated).
        name1: The first name if numeric parts are used.
        first_name: The first name.
        given_name: The given name (also first name).
        name2: The second name if numeric parts are used.
        second_name: The second name.
        middle_name: The middle name.
        name3: The third name if numeric parts are used.
        patronymic: The patronymic (father-derived) name.
        matronymic: The matronymic (mother-derived) name.
        name4: The fourth name if numeric parts are used.
        name5: The fifth name if numeric parts are used.
        tail_name: A secondary last name.
        last_name: The last/family name name.
        maiden_name: The maiden name (before marriage).
        prefix: A prefix to the name (e.g. "Mr").
        suffix: A suffix to the name (e.g. "Jr").
        alias: If this is an alias name.
        name_prop: The property to set the full name on.
        is_weak: If this is a weak alias name.
        quiet: If this should not raise errors on invalid properties.
        lang: The language of the name.
        origin: The origin of the name (e.g. a GPT model).
    """
    if not is_weak:
        set_name_part(entity, "firstName", given_name, quiet, lang, origin)
        set_name_part(entity, "firstName", first_name, quiet, lang, origin)
        set_name_part(entity, "secondName", second_name, quiet, lang, origin)
        set_name_part(entity, "middleName", middle_name, quiet, lang, origin)
        set_name_part(entity, "fatherName", patronymic, quiet, lang, origin)
        set_name_part(entity, "motherName", matronymic, quiet, lang, origin)
        set_name_part(entity, "lastName", last_name, quiet, lang, origin)
        set_name_part(entity, "lastName", maiden_name, quiet, lang, origin)
        set_name_part(entity, "firstName", name1, quiet, lang, origin)
        set_name_part(entity, "secondName", name2, quiet, lang, origin)
        set_name_part(entity, "middleName", name3, quiet, lang, origin)
        set_name_part(entity, "middleName", name4, quiet, lang, origin)
        set_name_part(entity, "middleName", name5, quiet, lang, origin)
        set_name_part(entity, "lastName", tail_name, quiet, lang, origin)
    if alias:
        name_prop = "alias"
    if is_weak:
        name_prop = "weakAlias"

    # Provenance for full names created from parts
    full_origin = origin
    if full is None or len(full) == 0:
        full_origin = ORIGIN_INFERRED
    full = make_name(
        full=full,
        name1=name1,
        first_name=first_name,
        given_name=given_name,
        name2=name2,
        second_name=second_name,
        middle_name=middle_name,
        name3=name3,
        patronymic=patronymic,
        matronymic=matronymic,
        name4=name4,
        name5=name5,
        tail_name=tail_name,
        last_name=last_name,
        prefix=prefix,
        suffix=suffix,
    )
    if full is not None and len(full):
        entity.add(name_prop, full, quiet=quiet, lang=lang, origin=full_origin)


def split_comma_names(context: Context, text: str) -> list[str]:
    """Split a string of multiple names that may contain company and individual names,
    some including commas, into individual names without breaking partnership names
    like "A, B and C Inc" or individuals like "Smith, Jane".

    To make life easier, commas are stripped from company type suffixes like "Blue, LLC"

    If the string can't be split into whole names reliably, a datapatch is looked up
    under the `comma_names` key, which should contain a list of names in the `names`
    attribute. If no match is found, the name is returned as a single item list,
    and a warning emitted.
    """
    text = squash_spaces(text)
    if len(text) == 0:
        return []

    # Check early for overrides of cases where splitting on comma is a mistake.
    res = context.lookup("comma_names", text)
    if res:
        return cast(list[str], res.names)

    text = REGEX_CLEAN_COMMA.sub(r" \1", text)
    # If the string ends in a comma, the last comma is unnecessary (e.g. Goldman Sachs & Co. LLC,)
    if text.endswith(","):
        text = text[:-1]

    if not REGEX_AND.search(text) and not REGEX_LNAME_FNAME.match(text):
        names = [n.strip() for n in text.split(",")]
        return names
    else:
        if ("," in text) or (" and " in text):
            res = context.lookup("comma_names", text)
            if res:
                return cast("list[str]", res.names)
            else:
                context.log.warning("Not sure how to split on comma or and.", text=text)
                return [text]
        else:
            return [text]


@dataclass
class Regularity:
    is_irregular: bool
    suggested_prop: str | None = None


def _is_single_token(string: str) -> bool:
    """Use is_dense_script as a proxy for "separates name parts using spaces"

    e.g. "김정은"(Kim Jong Un) doesn't have spaces
    and what we mean by single token in this context is "John" or "Foopie"
    """

    if not is_dense_script(string):
        return " " not in string
    return False


def _check_suggesting_heuristics(
    entity: Entity, string: str, names_spec: NamesSpec
) -> Regularity | None:
    # The flags for datasets to opt into suggesting heuristics are super verbose.
    # The idea is to rather introduce additional heuristics with different names
    # than have very general heuristics like 'suggest_person_weak_alias' and keep
    # adding conditions to them, making the logic in each rule too hard to understand.
    # If we really do end up with a lot of heuristics, we could consider a rule engine
    # with rules like:
    #
    # [{  "short_name": "suggest_person_single_token",
    #     "suggested": "weakAlias",
    #     "preprocess": ["strip_prefixes"],
    #     "if": {"schema": "Person", "is_single_token": True}
    #   }, ...]

    # Single token Person name (after stripping prefixes) -> weakAlias
    if names_spec.suggest_weak_alias_person_single_token and entity.schema.is_a(
        "Person"
    ):
        if _is_single_token(remove_person_prefixes(string)):
            return Regularity(is_irregular=True, suggested_prop="weakAlias")

    # Organization name shorter than threshold, all uppercase -> abbreviation
    threshold = names_spec.suggest_abbreviation_uppercase_org_single_token_shorter_than
    if threshold is not None and entity.schema.is_a("Organization"):
        if _is_single_token(string) and len(string) < threshold and string.isupper():
            return Regularity(is_irregular=True, suggested_prop="abbreviation")

    # LegalEntity but not Person name shorter than threshold, all uppercase -> abbreviation
    threshold = names_spec.suggest_abbreviation_non_person_single_token_shorter_than
    if (
        threshold is not None
        and entity.schema.is_a("LegalEntity")
        and not entity.schema.is_a("Person")
    ):
        if _is_single_token(string) and len(string) < threshold and string.isupper():
            return Regularity(is_irregular=True, suggested_prop="abbreviation")

    return None


def _check_schema_name_specs(string: str, spec: CleaningSpec) -> Regularity | None:
    for char in spec.reject_chars_consolidated:
        if char in string:
            return Regularity(is_irregular=True)

    string_lower = string.lower()
    for phrase in spec.reject_strings:
        if phrase.lower() in string_lower:
            return Regularity(is_irregular=True)

    # spec.allow_nullwords
    if not spec.allow_nullwords and is_nullword(string, normalize=True):
        return Regularity(is_irregular=True)

    # spec.min_length
    # Dense scripts e.g. Han (习近平 for Xi Jinping) use much fewer code points
    # ("characters") than latin, cyrilic etc. min_length is intended to catch
    # unrealistically short names so dense scripts are exempted to avoid false positives.
    if not is_dense_script(string) and len(string) < spec.min_length:
        return Regularity(is_irregular=True)

    # spec.max_length
    if len(string) > spec.max_length:
        return Regularity(is_irregular=True)

    # spec.single_token_min_length
    if _is_single_token(string) and len(string) < spec.single_token_min_length:
        return Regularity(is_irregular=True)

    # spec.require_space
    if spec.require_space and _is_single_token(string):
        return Regularity(is_irregular=True)

    # spec.reject_leading_digit
    if spec.reject_leading_digit and string[0].isdigit():
        return Regularity(is_irregular=True)

    return None


def check_name_regularity(entity: Entity, string: str | None) -> Regularity:
    """Determine whether a name string potentially needs cleaning."""
    string = squash_spaces(string or "")

    if not string:
        return Regularity(is_irregular=False)

    names_spec = entity.dataset.names
    spec = names_spec.get_spec(entity.schema)

    result = _check_suggesting_heuristics(entity, string, names_spec)
    if result is not None:
        return result

    if spec is not None:
        result = _check_schema_name_specs(string, spec)
        if result is not None:
            return result

    if contains_split_phrase(string):
        return Regularity(is_irregular=True)

    return Regularity(is_irregular=False)


def is_name_irregular(entity: Entity, string: str | None) -> bool:
    """Determine whether a name string is irregular and needs cleaning."""
    return check_name_regularity(entity, string).is_irregular


def check_names_regularity(entity: Entity, names: Names) -> tuple[bool, LangNames]:
    """
    Determine whether any name string in the given Names instance is irregular
    and needs cleaning.

    Returns a tuple of a boolean indicating whether any name string is irregular,
    and a Names instance based on that supplied, with any heuristic-suggested
    categorisation adjustments applied (e.g. suggesting that a name be moved
    from "name" to "alias" or "weakAlias").
    """
    is_irregular = False
    updated_suggested_data: dict[str, list[LangText]] = defaultdict(list)
    for key, names_values in names.as_langtexts():
        for name_val in names_values:
            regularity = check_name_regularity(entity, name_val.text)
            if regularity.is_irregular:
                is_irregular = True
            if regularity.suggested_prop is None:
                updated_suggested_data[key].append(name_val)
            else:
                updated_suggested_data[regularity.suggested_prop].append(name_val)
    updated_suggested = LangNames(**updated_suggested_data)
    return is_irregular, updated_suggested


def derive_original_values(original: Names, extracted: Names) -> dict[str, str]:
    """
    Derive an original_value for each value in extracted based on the values in original.

    For each value in extracted:
        (1) If some value in original matches it exactly, leave blank - no original_value needed.
        (2) If there's exactly one value in original, use that for all names.
        (3) If some value in original contains it, we can use that the value from original as original_value.
        Otherwise leave blank - this is best-effort only.
    """
    original_values: list[str] = []
    for _prop, values in original.as_langtexts():
        for value in values:
            original_values.append(value.text)
    original_values.sort()  # sort to pick deterministically regardless of input order

    derived_originals: dict[str, str] = {}
    for _prop, extracted_values in extracted.as_langtexts():
        for extracted_value in extracted_values:
            extracted_string = extracted_value.text

            if extracted_string in original_values:
                # (1) Exact match exists, no original_value needed.
                continue
            elif len(original_values) == 1:
                # (2) If there's exactly one value in original, use that for all names.
                derived_originals[extracted_string] = original_values[0]
            else:
                for original_string in original_values:
                    if extracted_string in original_string:
                        # (3) Extracted text is contained in original value, use as original_value.
                        derived_originals[extracted_string] = original_string
                        break
    return derived_originals


def apply_names(
    entity: Entity,
    *,
    original: Names,
    names: Names,
    lang: str | None = None,
    origin: str | None = None,
) -> None:
    """
    Apply the given names to the entity in the indicated props.

    If original contains more than one value, an original value is derived on
    best-effort a basis from the original names.

    Args:
        entity: The entity to apply names to.
        original: Original names, used if original_value needs to be derived.
        names: The names to apply to the entity, potentially altered or re-categorised from original.
        lang: The language for str values. Ignored for LangText values if they have lang set.
        origin: The origin of apply_names (e.g. a GPT model name)
    """
    derived_originals = derive_original_values(original, names)

    for prop, name_values in names.as_langtexts():
        for name in name_values:
            entity.add(
                prop,
                name.text,
                lang=name.lang or lang,
                origin=origin,
                original_value=derived_originals.get(name.text),
            )


def review_key_parts(entity: Entity, original: Names) -> list[str]:
    # Only use the non-empty props in the key so that adding props in
    # future doesn't change the key unless they're actually populated.
    # Both props and names within each prop are sorted for a stable key.
    key_parts = [entity.schema.name]
    for prop, names_values in sorted(original.as_langtexts(), key=lambda x: x[0]):
        key_parts.append(prop)
        for names_value in sorted(names_values, key=lambda n: (n.lang or "", n.text)):
            if names_value.lang is not None:
                key_parts.append(names_value.lang)
            key_parts.append(names_value.text)
    return key_parts


def _review_names(
    context: Context,
    entity: Entity,
    original: Names,
    suggested: Names | None = None,
    llm_cleaning: bool = False,
    default_accepted: bool = False,
) -> Review[Names]:
    """
    Post the given names for review, optionally after LLM-based cleaning, and return the review.

    Assumes that if suggested is supplied, it differs from original.
    """
    source_names = SourceNames(entity_schema=entity.schema.name, original=original)

    if llm_cleaning:
        if settings.OPENAI_API_KEY is None:
            context.log.warning(
                "LLM cleaning enabled but OPENAI_API_KEY not configured, falling back to non-LLM review."
            )
            origin = "analyst"
        else:
            suggested = clean_names(context, source_names)
            origin = LLM_MODEL_VERSION
    else:
        origin = "analyst"

    # We don't include suggested in the key so that we don't automatically invalidate
    # the reviews just by changing heuristic or LLM suggestions.
    # key_parts uses sorted names for a stable key regardless of source insertion order.
    key_parts = review_key_parts(entity, original)

    # For human readability, we only include the populated props in the source value.
    # Sort within each prop so the source_value JSON is stable when source order changes.
    populated_props: dict[str, list[str | dict[str, str | None]]] = {}
    for prop, vals in source_names.original.as_langtexts():
        items: list[str | dict[str, str | None]] = []
        for v in sorted(vals, key=lambda v: (v.lang or "", v.text)):
            if v.lang is None:
                items.append(v.text)
            else:
                items.append(cast(dict[str, str | None], v.model_dump()))
        populated_props[prop] = items
    source_value_data: dict[str, str | dict[str, list[str | dict[str, str | None]]]] = {
        "entity_schema": entity.schema.name,
        "original": populated_props,
    }

    source_value = JSONSourceValue(
        key_parts=key_parts,
        label="names",
        data=cast(JsonValue, source_value_data),
    )
    original_extraction = suggested or original
    original_extraction = original_extraction.simplified()
    review = review_extraction(
        context,
        source_value=source_value,
        original_extraction=original_extraction,
        origin=origin,
        crawler_version=NAMES_REVIEW_VERSION,
        default_accepted=default_accepted,
    )
    review.link_entity(context, entity)
    return review


def _original_has_lang(original: Names) -> bool:
    """Check if original names contain any LangText values with a language set."""
    for _prop, values in original.as_langtexts():
        for value in values:
            if value.lang is not None:
                return True
    return False


def review_names(
    context: Context,
    entity: Entity,
    *,
    original: Names,
    suggested: Names | None = None,
    is_irregular: bool = False,
    llm_cleaning: bool = False,
    default_accepted: bool = False,
) -> Review[Names] | None:
    """
    Determines whether names need cleaning and if so, posts them for review.

    If 'suggested' is not supplied, 'check_names_regularity' is used to determine
    if cleaning or review is needed, and potentially suggest categorisation.

    Names are considered to have been pre-determined to need cleaning/review if
    'is_irregular' is passed as True, or if 'suggested'
    is supplied and differs from 'original'. Crawlers that do their own suggestions
    should normally do those on the result of check_names_regularity, so that
    its suggestions don't override the crawler's suggestions.

    If 'llm_cleaning' is True, an LLM-based cleaning step is additionally done
    on 'suggested' if provided, otherwise on 'original', before posting for review.
    Any categorisation in 'original' and 'suggested' is disregarded and left to the LLM
    to determine. This can not be used with crawler-supplied suggestions and,
    and heuristic suggestions are not passed to the LLM.

    Returns None if no cleaning/review is needed and the original can be applied as-is.

    Args:
        context: The current context.
        entity: The entity to apply names to.
        original: The original categorisation of names. This is to convey to the
            analyst how the source data categorised the name string(s).
        suggested: The suggested categorisation of names. This contains an initial
            categorisation where the source dataset might have adjusted the categorisation
            based on heuristics specific to that dataset.
        llm_cleaning: Whether to use LLM-based name cleaning.
        default_accepted: Whether to mark the review as accepted from the start, if one is created.
    """

    if original.is_empty():
        return None

    if llm_cleaning:
        assert suggested is None, (
            "Suggested names can't be supplied if LLM cleaning is enabled"
        )
        if _original_has_lang(original):
            # LLM cleaning returns plain strings, so per-value language will be dropped.
            # Use a separate review_names, apply_reviewed_names or apply_reviewed_name_string call
            # with the lang argument for each language instead.
            context.log.warning(
                "Names with LangText language values and llm_cleaning=True are not supported together.",
                original=original,
            )

    # heuristic-based review unless suggestion was supplied
    if suggested is None:
        is_irregular_, suggested = check_names_regularity(entity, original)
        is_irregular = is_irregular or is_irregular_

    # heuristics didn't identify irregularity, and the crawler didn't suggest
    # re-categorisation, there's nothing to review.
    if not is_irregular and suggested == original:
        return None

    # human and optionally LLM-based review
    return _review_names(
        context,
        entity,
        original=original,
        suggested=suggested,
        llm_cleaning=llm_cleaning,
        default_accepted=default_accepted,
    )


def apply_reviewed_names(
    context: Context,
    entity: Entity,
    *,
    original: Names,
    suggested: Names | None = None,
    is_irregular: bool = False,
    lang: str | None = None,
    llm_cleaning: bool = False,
    default_accepted: bool = False,
) -> None:
    """
    Determines whether names need cleaning and if so, posts them for review.

    If 'suggested' is not supplied, 'check_names_regularity' is used to determine
    if cleaning or review is needed, and potentially suggest categorisation.

    Names are considered to have been pre-determined to need cleaning/review if
    'is_irregular' is passed as True, or if 'suggested'
    is supplied and differs from 'original'. Crawlers that do their own suggestions
    should normally do those on the result of check_names_regularity, so that
    its suggestions don't override the crawler's suggestions.

    If 'llm_cleaning' is True, an LLM-based cleaning step is additionally done
    on 'suggested' if provided, otherwise on 'original', before posting for review.
    Any categorisation in 'original' and 'suggested' is disregarded and left to the LLM
    to determine. This can not be used with crawler-supplied suggestions and,
    and heuristic suggestions are not passed to the LLM.

    Args:
        context: The current context.
        entity: The entity to apply names to.
        original: The original string(s) and their categorisation according to the data source.
        suggested: Optional suggestion of different categorisation of names.
        lang: The language of the name, if known.
        llm_cleaning: Whether to use LLM-based name cleaning.
        default_accepted: Marks the review as accepted from the start, if one is created.
    """
    review = review_names(
        context,
        entity,
        original=original,
        suggested=suggested,
        is_irregular=is_irregular,
        llm_cleaning=llm_cleaning,
        default_accepted=default_accepted,
    )

    if review is None or not review.accepted:
        apply_names(entity, original=original, names=original, lang=lang)
        return

    apply_names(
        entity,
        original=original,
        names=review.extracted_data,
        lang=lang,
        origin=review.origin,
    )


def apply_reviewed_name_string(
    context: Context,
    entity: Entity,
    *,
    string: str | None,
    original_prop: str = "name",
    lang: str | None = None,
    llm_cleaning: bool = False,
) -> None:
    """
    Clean the name(s) in the provided string if needed, then post them for review.

    Cleaned names are applied to an entity if accepted, potentially to a different
    property from 'original_prop' if cleaning proposed an alternative which was accepted
    or modified in review.

    Unaccepted reviews result in the name being applied to 'original_prop'.

    Also falls back to 'original_prop' with a warning if llm_cleaning is True
    but the LLM service is not configured.

    Args:
        context: The current context.
        entity: The entity to apply names to.
        string: The raw name(s) string.
        original_prop: The original property for the name according to the data source.
            Must be one of the ``Names`` model fields, e.g. "name" or "alias".
        lang: The language of the name, if known.
        llm_cleaning: Whether to use LLM-based name cleaning.
    """
    # Names tolerates unknown keys on validation (stored review payloads may carry
    # them), so a typo'd prop would otherwise silently produce an empty Names and
    # the entity would be emitted without any name.
    if original_prop not in Names.model_fields:
        raise ValueError(
            f"Invalid original_prop {original_prop!r}. "
            f"Expected one of: {', '.join(sorted(Names.model_fields))}"
        )
    original = Names(**{original_prop: string})

    apply_reviewed_names(
        context,
        entity,
        original=original,
        suggested=None,
        lang=lang,
        llm_cleaning=llm_cleaning,
    )


def assert_all_names_accepted(context: Context, *, raise_on_unaccepted: bool) -> None:
    """
    Raise an exception or warning with the number of unaccepted reviews
    for the current dataset and version.

    Call this at the end of a crawler that uses `review_names`,
    `apply_reviewed_names` or `apply_reviewed_name_string`.

    Args:
        context: The runner context with dataset metadata.
        raise_on_unaccepted: Whether to raise an exception if there are unaccepted
            reviews. If False, a warning will be logged instead.
    """
    assert_all_accepted(
        context,
        crawler_version=NAMES_REVIEW_VERSION,
        raise_on_unaccepted=raise_on_unaccepted,
    )
