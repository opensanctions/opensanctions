---
description: Spec for a read-only entity resolution viewer in kontrol — one canonical entity as a tree of its positive decisions with each record's statements, the negative and unsure decisions against it, and their history
date: 2026-12-23
tags: [kontrol, resolver, entity-resolution, statements, spec, read-only]
---

# Resolver viewer

A new read-only area of kontrol. The screens are mocked up in the "kontrol:
resolver (read-only)" row of the design canvas at
https://claude.ai/artifact/98epX5F3HjYqLxSF3LmwmH; where this file and the
mock-up differ, the mock-up is newer. The data model is restated here because
the design tool cannot read the code.

## Purpose

OpenSanctions merges records about the same person, company or vessel from
several hundred source datasets into one entity. Which records belong together
is a set of human and machine decisions held in one table. When a merged entity
looks wrong (two people in one, or one person in two), someone has to find out
which decision caused it.

The viewer answers, for one entity:

1. Which IDs make up this entity, and which decision joined each?
2. What does each source record say on its own?
3. Which other records were decided to be *not* this entity, or left unsure?
4. What was decided earlier and later undone?

Nothing can be decided, changed or removed here. The last column of each
cluster line is kept free for actions later.

Users are a handful of data analysts and engineers who know the data model and
arrive with an ID copied from somewhere else.

## Concepts

- **Source record**: an entity as one dataset published it, with an ID the
  crawler made, e.g. `ofac-35096`, `gb-hmt-14196`, `eu-fsf-eu-7306-11`.
- **Cluster**: the source records decided to be the same real-world thing.
- **Canonical ID**: the one ID that stands for a cluster. Either a Wikidata QID
  (`Q7747`) or a generated ID (`NK-` plus 22 characters, e.g.
  `NK-7mzQbsSNixbSdMGZxAbPjh`). A QID wins over an `NK-` ID, which wins over a
  source ID.
- **Decision**: one row saying two IDs are the same (`positive`), different
  (`negative`) or undecidable (`unsure`).
- **Statement**: one value of one property of one source record, e.g.
  `ofac-35096 · name · "PUTIN, Vladimir Vladimirovich"`.

## Data model

Two tables in one PostgreSQL database. Neither is owned by kontrol.

### `resolver`: the decisions

| Column | Type | Meaning |
| --- | --- | --- |
| `id` | integer | row key, no meaning |
| `target` | text | one ID of the pair; always the "heavier" of the two |
| `source` | text | the other ID of the pair |
| `judgement` | text | `positive`, `negative`, `unsure`; also `no_judgement`, which the viewer never shows |
| `score` | float, nullable | matcher score; only on `no_judgement` rows, so never shown |
| `user` | text | who decided: a person's account name or the name of an automated job |
| `created_at` | text | ISO timestamp, UTC, e.g. `2026-11-03T14:22:07.123456` |
| `deleted_at` | text, nullable | ISO timestamp; set when the row was superseded or removed. `NULL` means live |

How to read it:

- **A row is an undirected pair.** `target` and `source` are only an ordering
  (QID over `NK-` over source ID, then alphabetical). The UI should never
  present the two as "from" and "to".
- **At most one live row per pair.** Changing a decision sets `deleted_at` on
  the old row and inserts a new one with the same timestamp as `created_at`.
  Removing a decision only sets `deleted_at`.
- **A cluster is everything connected by live `positive` rows.** It is a graph,
  not a star: a record may be attached to another source record, or to an
  older `NK-` ID that is itself attached to the canonical. Typical chain:
  `gb-hmt-14196 ↔ NK-abc… ↔ Q7747`.
- **`NK-` IDs are only connectors.** They have no data of their own. A cluster
  may contain several: one canonical, others left over from earlier merges.
- **`negative` and `unsure` rows join two specific IDs**, usually one in this
  cluster and one in another. One negative row between any two members keeps
  the two clusters apart as a whole.
- **`no_judgement` rows are a matcher's suggestions**, not decisions. The
  viewer leaves them out of every tab, count and timeline, live or deleted.
- Sizes, measured on the statement table in December 2026 over 4.1 million
  entities: the median entity has 4 to 7 statements, 99.8% have under 128, 84
  have 512 or more and none reaches 2,048. The most source records in one
  entity is 145. A whole entity therefore fits on one page without paging.

### `statement`: what each source record says

| Column | Type | Meaning |
| --- | --- | --- |
| `id` | text | statement key (a hash) |
| `entity_id` | text | the source record's ID |
| `canonical_id` | text | the cluster's canonical ID *when the dataset was last loaded* |
| `prop` | text | property name: `name`, `birthDate`, `nationality`, `topics`, … |
| `prop_type` | text | type of the value: `name`, `date`, `country`, `identifier`, `topic`, `entity`, `string`, `url`, … |
| `schema` | text | type of the entity: `Person`, `Company`, `Organization`, `Vessel`, `Sanction`, … |
| `value` | text | the cleaned value, e.g. `1952-10-07`, `ru` |
| `original_value` | text, nullable | the value as the source wrote it, when cleaning changed it, e.g. `7 Oct 1952`, `Russian Federation` |
| `dataset` | text | dataset name, e.g. `us_ofac_sdn` |
| `origin` | text, nullable | how the value was produced when not read directly, e.g. an extraction model's name |
| `lang` | text, nullable | language code of the value, e.g. `rus` |
| `external` | boolean | true when the statement comes from an enrichment source as a candidate, not yet accepted as part of the entity |
| `first_seen` | datetime, nullable | when this value first appeared in the dataset |
| `last_seen` | datetime, nullable | when it was last confirmed |

How to read it:

- **A source record is all statements with one `entity_id`.** A record usually
  has a handful; the largest are Wikidata records with several hundred.
- **One special statement per record has `prop = id`**; its `value` repeats the
  ID. It carries the record's own `first_seen` and `last_seen` and is not shown
  as a property.
- **A property can have many values** (several names, several nationalities).
- **`prop_type = entity` values are IDs of other entities** and should link to
  the viewer for that ID.
- **A QID is a source record too.** Datasets derived from Wikidata publish
  statements with `entity_id = Q7747`. So a QID canonical has statements of its
  own; an `NK-` canonical never does.
- **One `entity_id` can appear in more than one dataset** (always true for
  QIDs). Group a record's statements by dataset.
- **`canonical_id` can be stale.** It is written when the dataset is loaded;
  the resolver may have changed since. The live answer is always the resolver.
- **A member may have no statements**: its dataset was retired or not loaded.
  The decision row still exists.

## Database access

Both tables are in zavod's database, behind `ZAVOD_DATABASE_URI` and
`getZavodDb`. kontrol reads them and never writes them.

- **Neither table is under zavod's migrations.** `resolver` is created by
  nomenklatura when zavod first opens the resolver; `statement` when a dataset
  is first loaded. A database can therefore hold positions and reviews and
  neither of these.
- **An area checks only the tables it uses.** `getZavodDb` and `zavodForPage`
  take the tables the caller needs; each is checked on first use and
  remembered. The resolver being unavailable does not stop positions or
  reviews, and the reverse.
- **A table kontrol only reads is checked for missing columns.** A column
  kontrol does not know is ignored, since no row is copied. A table that does
  not exist is reported as missing, in one sentence.
- **The table types forbid writing**: every column of `resolver` and
  `statement` is read-only in `ZavodDatabase`.
- **Types as read:**
  - `resolver`: `id` number; `target`, `source` text; `judgement` one of
    `JUDGEMENTS` (`lib/core/nomenklatura.ts`); `score` number or null; `user`
    text; `created_at`, `deleted_at` text, the latter nullable. The two times
    are ISO strings, compared and sorted as text and never parsed to a date.
  - `statement`: all text except `external` (boolean) and `first_seen`,
    `last_seen` (naive UTC timestamps, read as UTC like zavod's other times);
    `original_value`, `dataset`, `origin`, `lang` and the two times are
    nullable.
- **Table names are fixed**, `resolver` and `statement`, as zavod uses them.
- **Indexes the viewer relies on**, all created by nomenklatura:
  `resolver.target`, `resolver.source`, `statement.entity_id`,
  `statement.canonical_id`. Every query of the viewer starts from an ID or a
  short list of IDs (at most 145) and uses one of these; none scans
  `statement`.
- **Tests** use the copies in `test/zavod.sql`, with those indexes, kept in
  step with `nomenklatura/db.py` and `nomenklatura/resolver/resolver.py` by
  hand as the other tables are.

Changes outside the resolver area that this needs:

- `lib/core/zavod.ts`: the two table types, the per-table check, the
  missing-only rule for read-only tables
- every caller of `getZavodDb` and `zavodForPage` in positions and reviews
  names its tables
- `test/zavod.sql`: both tables
- `DESIGN.md` ("Two databases") and `README.md`: what zavod's database holds,
  and the per-area check

## Read operations

The area `lib/resolver/`, behind `resolver:read`, which `data-viewer` holds.
The pages call these in-process; the API exposes the same three.

| Operation | Route | Returns |
| --- | --- | --- |
| `listDecisions` | `GET /api/resolver/decisions` | rows of the resolver as stored, filtered, sorted and paged |
| `getEntity` | `GET /api/resolver/entities/{id}` | the entity any ID belongs to: canonical ID, members, decisions |
| `entityStatements` | `GET /api/resolver/entities/{id}/statements` | the statements of all its members |

- **Any ID is accepted and none redirects.** The entity names its
  `canonical_id`; the page redirects when that is not the ID asked for.
- **An ID is known** when a decision, live or deleted, mentions it or a
  statement has it as `entity_id`. A known ID joined to nothing is an entity
  of one; any other is a 404, "Nothing known about `<id>`".
- **An entity carries every decision that touches a member**, live and
  deleted, newest first, each with the ID outside the entity and that ID's
  own canonical. The tree, "Not the same" and History are three readings of
  that one list, made by the page.
- **A member is summed up from its statements**: their count, schemata,
  datasets, when the record was first and last seen, and the canonical IDs
  they were loaded with, which is how a stale record is told.
- **Statements come all at once**, ordered by member and property, with
  `dataset` and `prop` as filters.
- **The decisions list** filters by `id` (either side), `target`, `source`,
  `judgement`, `user` and `state`, sorts by creation or deletion time, and
  pages by `limit` (up to 10,000) and `offset` without a total. It is the
  entry page's list and the way in for analysis.
- **Suggestions** are returned only by the decisions list and only for
  `judgement=no_judgement`; the pages never ask for them.

## Screens

Names are not shown anywhere: an entity is its ID, and names are visible only
as statements. A user name is cut with an ellipsis and shown whole on hover. A
time is shown to the minute, with the full UTC value on hover.

### Entry: `/resolver`

- One input for an ID with an Open button; Enter submits. Any ID is accepted.
  It is a plain form to `/resolver?id=<id>`, which redirects to the entity.
- Below it, the newest 50 live decisions: time, user, judgement, and the two
  IDs of the pair, each a link to the viewer.
- An ID with no decision and no statements stays on this page, with the typed
  ID kept in the input and "Nothing known about `<id>`" above the list.
  `/resolver/<unknown id>` redirects here.

### Entity: `/resolver/<canonical id>`

**Title bar:**

- the canonical ID with a copy button, and its kind: Wikidata ID, generated ID
  or, for a record merged with nothing, source ID
- the schema; several schemata are listed in the warning colour
- counts of source records, datasets and statements
- a button that opens the entity on opensanctions.org; another ID is opened from the entry page, one click up the breadcrumb

**Tabs**, each with a count: *Cluster* (source records) · *Not the same*
(rows) · *History* (changes).

#### Cluster

One table. Each line is one ID and the one decision that joined it, indented
under the ID it was paired with, so every live positive row appears exactly
once.

- The tree is walked breadth-first from the canonical ID over the live
  positive rows. Which ID is the parent comes from that walk, not from the
  `target` and `source` columns.
- A row that closes a loop gets a second, dimmed line under the later of its
  two IDs: "also here, listed above".
- Columns: ID · note · joined by · joined · statements · last seen: what the
  resolver knows of the ID. The header stays while the lines scroll.
- An ID stays on one line however long: it is cut with an ellipsis, whole on
  hover, and a copy button shows on the line's hover.
- The note is one of: canonical; connector (an `NK-` ID that is not
  canonical); and the word *stale* in the warning colour, for a record whose
  statements carry another `canonical_id`. A record with no statements loaded
  says "none" in the statements column.
- A line with statements opens to show them as context, not as a second
  table: set in under the ID, in small type on the muted fill, without a
  header. Columns: property · value · language · schema · dataset · first and
  last seen. A property's name is written once for its run of values. A value that cleaning changed has a dotted underline and its
  original value on hover. An entity-typed value links to the viewer. A stale
  record's statements start with a line naming the `canonical_id` they were
  loaded with.
- An open line shows all of its statements; nothing is cut or paged.
- Lines start open when the entity has up to 10 source records and closed
  above that. Expand all and Collapse all switch every line.
- Filters: dataset and property. They apply to statements: a line is kept when
  it has a matching statement or leads to a line that has one, lines with
  matches are open, and kept lines without matches are dimmed. Loop lines are
  hidden while a filter is set.
- The dataset filter is over statements, and no ID is sorted by dataset.
- A record merged with nothing is the same page with one line.

#### Not the same

Live `negative` and `unsure` rows that touch any member, as two tables in that
order. Columns: other entity (the other ID's canonical) · record in this
entity · other ID · schema · user · time.

- Rows are sorted by the other entity, which is written once for its run of
  rows, so rows that lead to the same place sit together.
- The other entity and the other ID link to their viewer pages. The record in
  this entity switches to Cluster with its line selected, opened and scrolled
  into view.
- Filter: user.

#### History

Every decision row that touches a current member, live and deleted, newest
first. Columns: time · user · judgement · state · record in this entity ·
other ID.

- A superseded row is folded into the row that replaced it. A pair changed
  more than once shows every judgement it had, oldest first ("unsure →
  negative → positive").
- State is live or deleted, the latter in the danger colour with the
  `deleted_at` time on hover.
- A filter on judgement also finds a change by a judgement it had before.
- An other ID that is not a member links to its own page; a member links to
  its line in Cluster.
- Filters: judgement, state and user.

### Redirect

A non-canonical ID redirects to `/resolver/<canonical>?from=<id>#<id>`. The
page shows a notice, "`<id>` is part of this entity", with a Dismiss link.

The selected line is the URL's fragment: every line of the cluster has its ID
as anchor, and the line the fragment names is highlighted, opened and scrolled
into view. The other tabs link to a member the same way. Tab and filters are
query parameters (`tab`, `dataset`, `prop`, `user`, `judgement`, `state`); which lines
are open is not in the URL.

## Fit with kontrol

- "Resolver" is an entry of the main navigation, beside Reviews and Positions.
- Reading it needs the `data-viewer` role, the same as reviews and positions;
  the same information can be inferred from the public site.
- When zavod's database is unreachable or its tables have moved, the area
  answers with the one sentence the other zavod areas use.
- A judgement is a word in its status colour: `positive` success, `negative`
  danger, `unsure` warning.
- The URL holds the view: the ID in the path; tab, filters and `from` in the
  query.

## Out of scope

- Making, changing or removing decisions; merging and splitting.
- Searching for an entity by name. The way in is an ID.
- Matcher suggestions (`no_judgement` rows) and their scores.
- Names or captions for entities.
- A layout that compares values by property across records.
- A text search over statement values.

## Open

| Question | Affects |
| --- | --- |
| Whether history should also find rows of IDs that left the cluster entirely, which needs a second lookup by `statement.canonical_id` | History |
| Whether production's `statement` table is filled only by the ETL, which leaves external statements out (`load-db` includes them) | Cluster |