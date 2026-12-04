# Upgrading crawlers

Changes to how crawlers are written, newest first. Each entry links to the rule it
changed and says how to recognise a crawler written before it.

## 2026-12-04: PEP positions and term dates

A `position` lookup carries only the English position name. Topics come from
categorisation, and QIDs appear only in crawler code when the crawler emits at most three
positions. Presiding offices are modelled only when they add something the membership
lacks. PEP crawlers never hard-code term dates. See
[several positions](peps/index.md#several-positions-in-one-crawler),
[Wikidata QIDs](peps/index.md#creating-positions) and
[noticing a new term](peps/index.md#noticing-a-new-term).

Signal: `topics` or `wikidata_id` in a `position` lookup option, or literal term dates
passed to `h.make_occupancy`.

## 2026-11-15: Sanction dates

Sanctions crawlers aim to fill `listingDate`, `startDate` and `modifiedAt` on every
Sanction. Call [`h.finalize_sanction`][zavod.helpers.finalize_sanction] before
emitting each Sanction. See [dates](sanctions/index.md#dates).

Signal: a Sanction emitted without `h.finalize_sanction`, or `listingDate` copied to
`startDate` with `adopt_statement`.
