This project contains crawlers that import source data, such as sanctions lists and other KYC/AML screening data, into the FollowTheMoney entities. It puts an emphasis on data cleaning. Much of the input data is semi-structured information published by government bodies - often rife with inconsistencies, manual data entry errors, etc. Our goal is to bring strict interpretation to these source datasets.

## Repo layout

* `zavod` contains an ETL framework for crawlers, including definitions for metadata (`zavod.meta`), entity structure (`zavod.entity.Entity`) and crawler context (`zavod.context.Context`).
    * To discover which schemata and properties are available, use the `ftm ref` command group — the authoritative, always-current view of the model:
        * `ftm ref schemata` — list all schemata (add `--matchable` to filter)
        * `ftm ref schema Person` — one schema with all its (inherited) properties
        * `ftm ref types` / `ftm ref type country` — list property types, or detail one with its allowed values
        * `ftm ref prop Person:nationality` — one property's type and allowed values
      Output is a formatted table in a real terminal, but JSON whenever the output is captured — so when you run these, you'll always get JSON. Pipe to `jq` to extract fields, e.g. `ftm ref schema Person | jq -r '.properties[] | "\(.name) [\(.type)]"'` (`.properties` is a list, not keyed by name).
    * Data cleaning functions from `rigour` are documented at: https://rigour.followthemoney.tech/
    * Write code for all zavod functions in `zavod/zavod/tests`.
    * Run tests using `cd zavod && pytest zavod/tests/`.
    * Run `cd zavod && mypy --strict --exclude zavod/tests zavod/` after each change to zavod.
* `datasets` contains crawlers. Each crawler is defined using a `.yml` file (eg. `datasets/us/ofac/us_ofac_sdn.yml`), and a code file (often `crawler.py`, but defined using the `entry_point` key of the dataset `.yml`). The dataset has a `name`, which is based on the `.yml` file name stem (e.g. `us_ofac_sdn`).
    * To run a crawler: `zavod crawl <file_path>` in the project root. Running crawl several times might re-use the same data fetched in the initial run (`context.fetch_resource`).
    * When a crawler encounters uncertainty in any of the data it is parsing, it should crash or produce an error instead of emitting ambiguous data.
    * Crawlers use `lookups` to override specific values for entity properties of a particular type. For ambiguous data, individual cases can be clarified by adding lookups.
    * Each crawler run writes its output (`issues.json`, `issues.log`, `statements.pack`, exports) to `data/datasets/<dataset_name>/_artifacts/<run>/`. Run folders sort chronologically, and some hold only a backfilled `index.json`, so find the latest copy of a file by globbing for it: `ls data/datasets/<dataset_name>/_artifacts/*/statements.pack | tail -1`. Source data fetched by `context.fetch_resource` stays in `data/datasets/<dataset_name>/`.
    * To see a dataset's state in production — whether the latest run failed and since when, links to its archived artifacts, the current issues, and assertion drift — run `python -m contrib.maintenance.diagnose <dataset_name>` from the repo root.
    * Crawlers commonly do `from zavod import helpers as h`. The relevant code is in `zavod/zavod/helpers`. Use this pattern over direct imports.
* `ui` contains a NextJS user interface for reviewing and verifying information from crawlers. The contained table structures need to match those in `zavod.stateful`.
* `zavod/docs` documents the zavod framework, as well as best practices, especially with regards to semantic issues like Politically Exposed Persons

## Navigating the knowledge base

Use search (grep/glob/find) to find the most relevant starting document. Once you have opened a document, follow its cross-reference links to gather related context as needed — the links are curated and encode domain relationships that keyword search misses. Avoid following links more than two hops from your starting document. If something remains unclear, fall back to search or ask.

## Content guidelines

* Where a rule, procedure or example belongs is set by `zavod/docs/skills_layout.md`. Read it before creating or editing a skill, `.claude/docs` or `zavod/docs`, block content that it puts elsewhere, and review such changes with `/review-docs`.
* Refer to the [documentation styleguide for the broader FollowTheMoney ecosystem](https://github.com/opensanctions/followthemoney/blob/main/docs/styleguide.md).
* Do not assume that existing crawlers are implemented according to current best practices. Only use patterns in existing crawlers to update the documentation when prompted to, and in that case, identify specific patterns and propose specific aspects as separate concepts.
* Keep documentation files under 500 lines. Split documentation into more specific files at conceptual/logical boundaries at the latest when approaching this limit.
* The audience of `zavod/docs` is crawler maintainers and zavod maintainers at OpenSanctions as well as non-staff users of the zavod framework.

## Task-specific guides

* Writing a PEP crawler: use the `/crawler-pep` skill
* Writing a sanctions crawler: use the `/crawler-sanctions` skill
* Debugging a failing crawler: use the `/debug-crawler` skill
* Standardising a dataset's metadata: use the `/dataset-metadata` skill
* Reviewing a crawler, a dataset or a crawler PR: use the `/review-crawler` skill
* General crawler patterns (helpers, lookups, FTM schemata, qsv analysis): `.claude/docs/crawler-guide.md`
* Filing a dataset issue or marking a source outage — only when a human asks for it in an interactive session, never in an automated run: `.claude/docs/issue-filing.md`
* Investigating past versions of dataset runs on the https://data.opensanctions.org archive (entity counts over time, when an entity disappeared, failed runs): `.claude/docs/archive-investigation.md`

## External contributions and AI tools

This section applies when you help a new external contributor.

* An external contributor is one whose `git config user.email` does not end in `@opensanctions.org`.
* If they are external, before you open a PR, check `git log --oneline origin/main --author="$(git config user.email)" | wc -l` to see how many commits the contributor has merged, and if they are new, read the "Contributing & AI tools" section in `README.md`.

## Coding hints

* NEVER try to install new packages or on-board new services without being explicitly promoted to do so.
* Assume the venv you're running in has `zavod` configured.
* Write code that is specific (eg `if var is None:`, not `if var:`) and breaks with an error when encountering unexpected conditions. Distrust all input, especially from the source files.
* All zavod code needs to be fully typed, unit tested and thoroughly documented.
* When adding type hints, use the container types such as `set`, `tuple` or `dict` instead of the now-deprecated `typing.Set`, `typing.Tuple` or `typing.Dict`, and `str | None` instead of `Optional[str]`.
* Use `rigour.mime.types` constants for MIME types, not string literals.
* Inline a constant when you can only understand its value together with the code at the use site (e.g. XPath selectors, regexes with capture groups, one-off request payloads, Zyte actions, single label strings). Keep it named when a maintainer reads or changes it without reading the logic.
* All new crawlers should be written using typed Python. Suggest adding types to existing ones.
* We use `lxml` for parsing HTML/XML, and `context.fetch_` functions the retrieve online data. Other libraries are listed in `zavod/pyproject.toml`. NEVER use beautifulsoup, or the Python stdlib xml modules.
* For crawlers that traverse HTML using XPath expressions, use the sensibly-typed helpers in `zavod.helpers.html` (`h.xpath_element(s)`, `h.element_text`). Raw `.xpath()` returns `Any` and fails the `mypy --strict` check enforced on datasets by the `mypy-datasets` pre-commit hook.
* Lint crawler changes with `contrib/lint_dataset.sh <path>`, which runs prek, and other changes with `prek run --files <path>`, not bare `ruff`/`mypy`, which miss the repo config and the hook exclusions.
* Prefix commit messages and GitHub issue titles with `[dataset_name]`, e.g. `[us_ms_med_exclusions] Source website down`.
