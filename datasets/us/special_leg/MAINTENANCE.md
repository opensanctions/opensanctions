# Maintaining us_special_leg

The dataset is maintained as the CSV files in `source_files/` next to the
crawler; edits are made as pull requests against them. Each file holds exactly
one act, report or designation authority, and the crawler rejects a file that
mixes several.

One row per entity per designation event: an entity named by successive editions
of the same list keeps one row per edition, keyed by `report-date`, and an entity
named by several acts appears in several files. Within one edition an entity must
appear only once, with all of its names collected in `aliases` — the crawler
rejects a name repeated within an edition.

The crawler merges all rows of an entity in one file (spelling variants of a
name share an entity ID) into a single Sanction spanning the designation: its
listing date is the earliest `report-date`, the latest edition's row decides
whether and when it ended, and an edition counts as an amendment only if it
changes the entry's `aliases`, `country` or `reason`.

## Columns

All files share the same header:

- `schema`: `Person` or `Company`.
- `name`: the name exactly as printed in the act, report or notice.
- `aliases`: additional names, separated by semicolons.
- `topics`: `debarment` for procurement exclusions, `sanction` for INKSNA.
- `program`: the full title of the act or list, verbatim. Every value must be
  matched in the `sanction.program` lookup in the yml; add a mapping when adding
  an act.
- `authority`: the body that issued the listing (e.g. United States Congress,
  U.S. Department of State).
- `reason`: the grounds for the listing, where the source states them.
- `report-date`: the publication date of the edition the row was taken from:
  the release of a Section 1286 list or Section 353 report, the publication of
  an INKSNA notice, or the enactment of an act. It keys the edition.
- `start-date` / `end-date`: when the listing takes effect and ends. INKSNA
  measures run for two years from the determination date. Acts set their own
  effective dates (Section 889: one year after enactment; Section 5949: five
  years). Section 353 rows leave `start-date` empty: a listing applies from
  its report, so the crawler copies the `report-date`. Section 1286 lists give
  no effective date, so their rows have none. An entity whose `start-date` is
  still ahead is tagged `reg.warn` until then, and with its `topics` after.
- `modified-date`: the publication date of the notice or edition that changed
  or ended an existing row, e.g. an INKSNA termination notice or the Section
  1286 edition that dropped an institution. Without one, the latest edition
  that changed the entry counts, and otherwise the first `report-date`.
- `country`: ISO 3166-1 alpha-2 code, or a value covered by the `type.country`
  lookup.
- `birth-date`: date of birth of a `Person`, where the source states it.
- `notes`: maintainer context, including judgment calls made while transcribing.
- `source_url`: the official act, report or notice the row was taken from;
  several URLs separated by semicolons.

## Adding a new act

Create a new file in `source_files/` with the same header, add the program
title to the `sanction.program` lookup with a new program key, describe the act
in `description`, and re-check `assertions`.

## Updating the Section 1286 list

Follow [SECTION_1286.md](SECTION_1286.md).

## Handling "Unreviewed Section 1286 list" warnings

The crawler searches the DoD Chief Technology Officer's site for published
Section 1286 lists, which appear as one post per fiscal year. A post is treated
as reviewed once one of the documents it links is the `source_url` of a
`source_files/section_1286.csv` row, so importing the new list — following
[SECTION_1286.md](SECTION_1286.md) — mutes the warning by itself.

The search is a keyword query, so a post that is not a list at all would keep
warning. None exist today; if one appears, skip it by URL in the crawler.

This detects new and re-issued documents. It does not detect an edit to the
bytes behind a URL that is already imported, and the three acts and one report
that are not published as a list — Sections 889, 5949 and 154, and the Section
353 report — are covered by `manual_check` rather than by any monitor.

## Handling "Hash mismatch" warnings on the Federal Register API

The crawler polls the API for new INKSNA determinations and rewrites
`fr_notices.csv`. Read each new notice, append or update a `source_files/inksna.csv`
row per designated foreign person (setting `modified-date` on an updated row),
then commit `fr_notices.csv` and update the hash in `crawler.py`.
