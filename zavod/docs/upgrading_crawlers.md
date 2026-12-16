# Upgrading crawlers

Changes to how crawlers are written, newest first. Each entry links to the rule it
changed and says how to recognise a crawler written before it.

## 2026-12-04: PEP positions and term dates

A `position` lookup option no longer carries `topics`; they come from categorisation.
QIDs are passed only when the crawler emits at most three positions. Presiding offices are
modelled only when they add something the membership lacks. PEP crawlers take term dates
only from the source. See
[several positions](peps/index.md#several-positions-in-one-crawler),
[Wikidata QIDs](peps/index.md#creating-positions) and
[noticing a new term](peps/index.md#noticing-a-new-term).

Signal: `topics` in a `position` lookup option, or term dates written into the crawler,
such as a table of terms.

## 2026-11-15: Sanction dates

Sanctions crawlers aim to fill `listingDate`, `startDate` and `modifiedAt` on every
Sanction. Call [`h.finalize_sanction`][zavod.helpers.finalize_sanction] before
emitting each Sanction. See [dates](sanctions/index.md#dates).

Signal: a Sanction emitted without `h.finalize_sanction`, or `listingDate` copied to
`startDate` with `adopt_statement`.
