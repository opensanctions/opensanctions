# Dataset metadata

Excellent dataset metadata is a relatively low-effort way to demonstrate the transparency which underpins OpenSanctions. Write it considering the perspective of data users ranging from startup software developers and business analysts, to investigative journalists and researchers.

Remember to give the context that people from different countries need to make sense of systems they are not entirely familiar with. Share what you learned when figuring out what a source dataset represents.

Metadata fields are user-facing prose. State only facts you can trace to a trustworthy public source. Knowledge addressed to future maintainers of the crawler — failure modes, source quirks, the purpose of a lookup — belongs in [YAML comments](#maintainer-notes-yaml-comments) instead.

Use the `.yml` extension.

## Title

As close as possible to an official title for what this dataset contains, starting with the name readers use to find it in a sorted list:

- Start with the short English name of the issuing country, never possessive: `Canada Members of Parliament`, not "Members of the Canadian Parliament" or "Canada's Members of Parliament".
- Datasets issued by international bodies start with the issuer's name or established acronym instead: `EU Financial Sanctions Files (FSF)`, `UN Security Council Consolidated Sanctions`, `INTERPOL Red Notices`.
- Keep the agency acronym directly after the country when it identifies the list (`US OFAC Specially Designated Nationals (SDN) List`, `US SEC Litigation Releases`), and keep established list acronyms or original-language names in parentheses (`Mongolia Members of the State Great Khural`, `Slovakia Public Sector Partners Register (Register partnerov verejného sektora)`).
- If the dataset is a subset of its source data, try to capture that: e.g. `Plural Legislators` if the Plural portal includes committees but the dataset only captures the legislators.

## Summary

A short line (50–90 characters — aim just above the lower bound) shown with the title in search results and listings.

- One plain sentence or fragment, no trailing period.
- Complement the title: add what it doesn't already convey (kind of measure, scope, legal basis) rather than repeating title words.
- No humor, no editorializing.

## Description

One to three short paragraphs describing the scope of the dataset. Write for a compliance or domain-expert reader, not an engineer.

- Open with what the dataset covers, and the institutional or legal context a reader from another country needs: what kind of body issues it, under what mandate, what inclusion on the list means.
- Describe scope boundaries: what is included and excluded, current-only vs. historical coverage, any period the dataset is limited to.
- Note significant limitations that affect how a reader should trust or interpret the data — for example a dataset maintained manually because the source is a PDF or behind an access block, or coverage that updates irregularly.
- Write time-agnostic prose (in the `summary` too): describe the source's ongoing purpose ("Members of parliament, updated after each election"), not the current snapshot ("Members since the 2023 elections").

Keep out of the description:

- Per-record field listings ("records each person with their name, gender and date of birth") — that is visible from the data and its statistics, and drifts as the crawler changes.
- Routine ETL mechanics: fetching, parsing, pagination, lookups.
- Sourcing narration ("the data is sourced from the official website") — that is what `publisher` and `data.url` convey.
- Counts of members, seats or records (in the `summary` too), which go stale with each update.

## Maintainer notes (YAML comments)

Document technical knowledge about the crawler as `#` comments in the `.yml`, adjacent to the thing they explain:

- A top-of-file comment block for crawler-level notes: known failure modes and how to handle them, source publication quirks, runbooks for recurring warnings.
- A short comment above each lookup that is not a plain type lookup (`type.country`, `type.date`, …), explaining its structure and purpose: what raw values it matches, and what the crawler does with the result.

Comments record known facts — observed failures, documented source behaviour, decisions that were made — never speculation. Keep existing comments that still hold. Good examples: `datasets/cn/sanctions/cn_sanctions.yml` (a runbook for handling designation-notice warnings), `datasets/fr/tresor/fr_tresor_gels_avoir.yml` (one-line annotations on the groups within a large lookup).

## Properties

### Basics

The dataset name is the `.yml` file name stem, e.g. `us_ofac_sdn`; don't set `name` in the file.

- `entry_point` e.g. `crawler.py:crawl_peps` - the file name, optionally followed by a method name called by the zavod `crawl` command. Defaults to the `crawler.py:crawl` calling an entry point in the dataset directory.
- `prefix` - The prefix used by entity id helpers, e.g. `gb-coh` or `ofac` - try to make this short but unique across datasets, unless you would like different datasets to intentionally generate overlapping keys. See the [entity ID guide](best_practices/entity_id.md) for the shape and stability rules that apply to IDs.
- `url` - the home page or most authoritative place where someone can read about this particular dataset at its source. E.g If a source publishes 5 different datasets, try to link to the page describing the data actually contained in this dataset.
- `disabled` - boolean, default `false`. Set to `true` for datasets that should not be crawled at the moment: no crawl job is deployed and the coverage frequency is forced to `never`.
- `deprecation` - a Markdown notice shown on the dataset's page. Setting it marks the dataset as deprecated and requires `coverage.end`. See [Deprecating a dataset](best_practices/deprecation.md).
- `hidden` - boolean, default `false`. Set to `true` to keep the dataset out of the listings on the website and other user interfaces, and out of search engines, while still running and publishing it. Its page stays reachable by URL.

### Data Coverage

- `coverage`
    - `frequency` - e.g. `daily`, `weekly`, `monthly`, `never`. This represents how often it is expected that this dataset will be updated. It conveys to users how often to expect updates, and is used to derive a crawling schedule unless one is defined explicitly. House defaults by dataset type:
        - sanctions and wanted lists: `daily`
        - PEP sources (legislatures, governments): `monthly`
        - company registries and other bulk sources: `weekly`
        - frozen one-off dumps: `never`, with an explicit `schedule` (usually `@monthly`) so exports stay consistent with FollowTheMoney updates.
    - `start` - The date the dataset was first included in the `default` collection — i.e. the date the crawler was added to OpenSanctions. Use today's date when scaffolding a new crawler. A string in the format `YYYY-MM-DD`. Do **not** set this to the date the source data begins covering (e.g. an election date or the start of a parliamentary term).
    - `end` - The end date of a dataset which covers only a specific period in time, e.g. for a dataset specific to a data dump or parliamentary term. A string in the format `YYYY-MM-DD`. Future dates imply an expected end to the maintenance and coverage period of the dataset. Past end dates result in the datasets last_change date being fixed to that date, while its last_exported date remains unchanged.
    - `schedule` - a cron style schedule defining what time and frequency a crawler should run, e.g `30 */6 * * *`. The deployed schedule is resolved as `coverage.schedule`, then `deploy.schedule`, then the mapping of `frequency` (falling back to daily); the minute is randomized per dataset to spread load, so only pin an exact time when it matters (e.g. right after the source's own publication time).
- `manual_check` - for datasets that need periodic human re-verification, e.g. manually maintained data or a source that changes without machine-readable signals. A maintenance script reports datasets whose check is due and bumps `last_checked`.
    - `last_checked` - quoted string `"YYYY-MM-DD"` (the exact format is required for the automatic update).
    - `interval` - number of days between checks.
    - `message` - what the reviewer should verify.

### Publisher

- `publisher`
    - `name` - The publisher's official name. If this is by default in a primary non-english language from the originating country, use that language here, and the english form in `publisher.name_en`.
    - `name_en` - Their name in English, ideally the official form, otherwise a translation.
    - `acronym` - Add if there's an official acronym, e.g. check in their domain name, footer, about page.
    - `description` - This can be one to two paragraphs of text. Use the publisher description field to explain to someone from a country other than the publisher who the publisher is, and why they do what they do.
    - `url` - The home page of their official website
    - `country` - The Alpha-2 or two-letter ISO 3166-1
    - `official` - `true` if the publisher is an authority overseeing the subject data, generally a government entity releasing their sanctions list or legislator data, otherwise `false`.

### Source data

- `data`
    - `url`- The link to a bulk download or API base URL or endpoint - ideally something you can use within the crawler via `context.data_url` to request the data, and which ideally returns a useful response when followed by dataset users. It's not the end of the world if you make other requests to expand the data available to the crawler.
    - `format` a string defining the format of the data at that URL, e.g. `JSON`, `HTML`, `XML`. A Zip file containing thousands of YAML files might be more usefully annoted with `YAML` than `ZIP` because it conveys the structural syntax of the data.
    - `lang` - ISO 639-3 code (e.g. `deu`, `slk`) of the source's primary language. It is applied as the default language of every statement the crawler emits, so set it when the source is predominantly in one non-English language.

### Tags

`tags` are a controlled vocabulary used to categorize datasets by shared attributes such as list type, publisher, target country, or sector. They support cross-referencing within specific scopes, such as distinguishing between sanctions, PEPs, and regulatory actions, and enable users to select the most relevant datasets for a given country, sector, or risk category.

Each tag begins with a prefix naming the dimension it describes:

- `list.*` - the type of list (e.g. `list.sanction`, `list.pep`, `list.debarment`, `list.export`).
- `sector.*` - the industry the dataset covers (e.g. `sector.financial`, `sector.maritime`, `sector.health`).
- `publisher.*` - the publisher's country, and the blocs or coalitions it belongs to (e.g. `publisher.fr`, `publisher.europe`, `publisher.mnfu`).
- `target.*` - the countries it is aimed at (e.g. `target.ru`, `target.kp`).
- `risk.*` - the risk theme its subjects are associated with (e.g. `risk.klepto`, `risk.slavery`).

A dataset usually carries tags from several of these dimensions.

Tags match by exact string, not by prefix: `list.pep.bulk` does not match `list.pep`. A sub-tag is usually applied alongside its base tag, as `list.pep.bulk` is with `list.pep`. Some sub-tags are applied without their base tag to keep a dataset out of the broader scope: `list.sanction.counter` is not tagged `list.sanction`.

**Note:** a `target.*` tag must not be the publisher's own country. A domestic list is already identified by its `publisher.*` tag.

You can find a full overview of available tags [here](https://www.opensanctions.org/docs/metadata/).

#### List types and risks

Choose the `list.*` tag by what being listed means for the subject:

- `list.sanction` - designations that freeze assets or prohibit dealings, including terrorist designations and proscribed organizations.
- `list.wanted` - people sought by law enforcement.
- `list.enforcement` - registers of enforcement actions, such as fines and rulings by a regulator.
- `list.debarment` - bans from an activity, such as public procurement, a regulated market, a healthcare program, or a company directorship.
- `list.export` - export control lists.
- `list.watch` - regulator warnings, security advisories, investment exclusions, and other watchlists that don't fit the types above; usually paired with a `risk.*` tag.
- `list.pep` - politically exposed persons.
- `list.pep.bulk` - added alongside `list.pep` for PEP datasets that should be left out of broad PEP cross-referencing, such as asset declaration registries and lists of sub-national officeholders.

Then add a `risk.*` tag that names the risk behind the listing, where one fits.

- `risk.terror` - terrorism or terrorist financing.
- `risk.misconduct` - breaches of conduct rules found by a regulator, court, or public body, such as fraud, market abuse, or unfitness to act.
- `risk.unlicensed` - financial services or gambling offered without the required authorization.
- `risk.tech` - technology security, such as military end users, restricted research partners, or untrusted telecoms equipment.
- `risk.klepto` - kleptocracy or grand corruption.
- `risk.slavery` - forced labor, human trafficking, or modern slavery.

The two dimensions are independent: a terrorist asset freeze list is `list.sanction` with `risk.terror`, and a list of fugitives wanted for terrorism is `list.wanted` with `risk.terror`.

#### Derived tags

Some tags are added automatically when the dataset is loaded, so don't set them by hand in the dataset YAML:

- `publisher.<country>` from `publisher.country`, when the publisher is `official: true`, the country isn't `zz`, and the dataset isn't tagged `list.pep`.
- `publisher.<bloc>` for each bloc the publisher country belongs to, under the same conditions. The blocs are defined in `PUBLISHER_BLOCS` in `zavod/meta/tags.py`.

Coalition tags that aren't derived from the publisher country, such as `publisher.mnfu`, are still set by hand.

`publisher.mnfu` marks the sanctions screening coalition. Unlike the derived tags, it doesn't go on every official dataset from a member. Set it only on official, active, primary `list.sanction`, `list.export`, `list.enforcement` and `list.debarment` datasets published by the EU, an EEA member state, Switzerland, the UK, the US, Canada, Australia, New Zealand, Monaco or Japan. The name refers to the Multinational Force Ukraine coalition, but this country set is fixed here and doesn't follow that coalition's membership.

### Deployment

The `deploy` section configures the Kubernetes job that runs the crawler in production. It is consumed by the deployment tooling, not by zavod itself. Override the defaults only when a crawler demonstrably needs it:

- `deploy`
    - `memory` / `memory_limit` - memory request and limit (defaults `700Mi` / `1600Mi`). See also the `ZAVOD_STORE_DUCKDB_MEMORY` and `ZAVOD_DELTA_DUCKDB_MEMORY` env var settings.
    - `cpu` / `cpu_limit` - CPU request and limit (defaults `200m` / `1600m`).
    - `env` - environment variables for the job, overriding those common to all jobs, e.g. `NOMENKLATURA_DUCKDB_THREADS: "2"`
    - `disk` / `disk_limit` - scratch disk (default `9Gi`) for crawlers that download large source archives.
    - `premium` - `boolean` - whether its compute instance may be evicted, restarting the job. Set to `true` for jobs running for several hours.
    - `schedule` - cron schedule; only consulted when `coverage.schedule` is not set.
    - `run_on_change_files` - list of globs, relative to the dataset directory (default `["**/*"]`, all files in the directory). A deploy that changes any matching file starts an immediate run of the crawler. Datasets that share a directory list only their own YAML and code files, so that a change to one dataset does not start a run of the others.

!!! info "Diagnosing out-of-memory failures"
    When an export fails, the error says which part ran out: an OutOfMemoryException naming duckdb_batch.py is the store, one in runtime/delta.py is the delta, and exit code 137 means the container ran out, usually because DuckDB's limits leave too little for Python.

### Continuous Integration

- `ci_test` - boolean, default `true`. If true, the crawler is run when its python or yaml is modified in CI. Set to false for extremely slow crawlers, those that make many Zyte requests, or those that require credentials, and then take extra care when modifying them.

### Exports

- `exports` - An array of strings matching the [export formats](https://www.opensanctions.org/docs/bulk/), e.g. `"targets.nested.json"`. The default is best for most cases.
- `load_statements` - Whether the statements should be loaded to a SQL table after the run. Usually `false` for collections and enrichment targets like company registries, and true for normal datasets and enrichers.
- `resolve` - boolean, default `true`. Whether entities are resolved to canonical (deduplicated) IDs. Set to `false` only for special-purpose datasets that must retain their local IDs.
- `full_dataset` - the name of the complete dataset a subset is derived from; required for datasets used as local enrichment targets, so that matches can be expanded from the full data.

### Date formatting

- `dates` - date formatting used by [helpers.apply_date and apply_dates](helpers.md#zavod.helpers.apply_date) but also accessible via the context for use in `helpers.parse_date`. See the [date parsing guide](best_practices/dates_meta.md) for usage patterns and worked examples.
  - `formats`: Array of date format strings for parsing dates into partial ISO dates
  - `months`: Map where values like `März` are translated into keys like `"3"` so that it could then be parsed by a format string like `%m`

### HTTP options

HTTP requests for GET requests are automatically retried for connection and HTTP errors. Some of this retry behaviour can be configured from the dataset metadata if needed. A `Retry-After` header sent by the server is respected up to a maximum wait of 120 seconds per retry (`ZAVOD_HTTP_RETRY_BACKOFF_MAX`).

- `http`
    - `user_agent`: string, defaults to the value of the FTM_USER_AGENT setting. Set a custom value for the `User-Agent` header if needed.
    - `timeout`: integer in seconds, default `60`. Connect and read timeout for the context HTTP session. Increase it for sources that are slow to respond.
    - `zyte_timeout`: integer in seconds, default `300`. Connect and read timeout for Zyte API requests, which is separate because the timeout covers a whole proxied fetch — exit node selection, browser rendering and Zyte's own ban retries — rather than a single request to the source. Lower it only to fail faster on a source known to be unreachable; timing out below Zyte's own budget discards work it has already done.
    - `backoff_factor`: float, default `1`. [Scales the exponential backoff](https://urllib3.readthedocs.io/en/stable/reference/urllib3.util.html#urllib3.util.Retry.DEFAULT_ALLOWED_METHODS:~:text=with%20None.-,backoff_factor,-(float)%20%E2%80%93).
    - `max_retries`: integer in seconds, default `3`
    - `min_interval`: float in seconds, default `0` (no pacing). Minimum time between the start of one request and the next, for sources with a rate limit. It applies to all requests made using the context's HTTP session, whichever host they go to. Cached responses don't wait, and automatic retries follow `backoff_factor` instead.
    - `retry_methods`: List of strings, [default](https://urllib3.readthedocs.io/en/stable/reference/urllib3.util.html#urllib3.util.Retry.DEFAULT_ALLOWED_METHODS) `['DELETE', 'GET', 'HEAD', 'OPTIONS', 'PUT', 'TRACE']`
    - `retry_statuses`: List of integers of HTTP error codes to retry, default `[413, 429, 500, 502, 503, 504]`.

### Validators

Besides the assertions below, the export stage runs a set of validators over the whole
dataset once it is in the store. They are all enabled by default; the `validators` block
switches individual ones off for a dataset whose finding has been reviewed and accepted.
Record the reason in a YAML comment — a disabled validator leaves no trace in the run
output.

- `validators`
    - `entity_reference`: boolean, default `true`. Warns when an entity-type property
      references an id that isn't in the dataset, or references an entity whose schema
      doesn't match the property's declared range (e.g. an `Ownership:asset` pointing at a
      plain `Organization` rather than a `Company`).

```yaml
validators:
  # Source models owned entities as plain Organizations; upgrading them is tracked in #1234.
  entity_reference: false
```

### Data assertions

Data assertions smoke-test the exported dataset against its expected shape. They run
as part of the export stage of `zavod run`; `zavod export` applies them to a development
run (pass `--no-validate` to skip them). A failed `min` assertion is an error and aborts
the export, while a failed `max` assertion emits a warning.

When creating count assertions, base them on a known healthy crawl. Set minima roughly
10–20% below the expected value to allow normal variation, unless the source has a known
hard minimum. Set maxima around twice the expected value to leave room for ordinary
growth while still catching duplication and runaway parsing.

### Maintaining assertion bounds

A violated bound is a signal to explain the latest run, not an instruction to fit the
envelope around any output. Compare the run with the last successful statistics and, when
needed, its delta or source history.

When a count change is legitimate, move the bound outward from the observed value and
round it in the safe direction:

- Lower a failing minimum to about 80% of the observed count.
- Raise a failing maximum to about twice the observed count.

Do not update a bound when the output collapsed, exploded or otherwise cannot be
explained. Repair the crawler or source access instead. For `property_fill_rate`, stay
within the 0–1 domain and choose a small margin that preserves the assertion's intended
quality signal; count rounding and doubling do not apply.

A basic assertion block can look like this:

```yaml
assertions:
  min:
    schema_entities:
      Person: 160  # at least 160 Person entities
      Position: 30  # at least 30 Position entities
    entities_with_prop:
      Company:
        taxNumber: 10  # at least 10 Companies have a tax number set
  max:
    schema_entities:
      Person: 400  # at most 400 Person entities
      Position: 80  # at most 80 Position entities
```


#### Assertion types

**`entity_count`** asserts on the total number of entities in the dataset.

**`schema_entities`** asserts on the number of entities of a given schema.

**`country_entities`** asserts on the number of entities associated with a country in any of its properties. All properties with type `country` are considered (among them the usual suspects such as `country`, `jurisdiction` and `citizenship`). Countries are given as ISO 3166-1 Alpha-2 country codes.

**`countries`** asserts on the number of distinct countries expected to appear in the dataset.

**`entities_with_prop`** asserts on the number of entities of a given schema that have a given property set.

**`property_fill_rate`** asserts on the proportion of entities of a given schema that have a given property set, expressed as a float between 0 and 1.

```yaml
assertions:
  min:
    property_fill_rate:
      Person:
        birthDate: 0.7  # at least 70% of Persons have a birth date
```
