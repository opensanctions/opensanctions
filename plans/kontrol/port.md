---
description: What kontrol takes from gosplan and from zavod UI and how each is changed on the way — gosplan's logic and model reshaped into areas, zavod UI's review and position behaviour rewritten as operations, the publication read, and what is deleted once kontrol has replaced both
date: 2026-12-22
tags: [kontrol, port, gosplan, zavod-ui, migration, cleanup]
---

# Port

kontrol is a new app in `opensanctions/kontrol/`. It is not a refactor of either
tool it replaces: both keep running, unchanged, until it has taken over.

## From gosplan

gosplan (`operations/gosplan`, about 6,000 lines) already has the architecture
of `architecture.md`, so kontrol starts as a copy of its code and is reshaped.

Taken:

- all of `lib/`: operations, zod schemas, `ApiError` classes, `act` and
  `endpoint`, the OpenAPI document, IAP verification, the sync, HubSpot and
  GitHub clients;
- `migrations/` under their names (`database.md`);
- `scripts/`: migrate, sync, check-openapi, check-styles; not `eval-similar`,
  which reads the retired memex database;
- `openapi.md`, the API's introduction and workflows, rewritten for the new
  paths and for accounts;
- the rules in its `AGENTS.md`.

Not taken:

- its styles and components, in the end: they come along as a temporary
  interface and are replaced when the screens are rebuilt on EP's parts
  (`design.md`);
- its `users` model and plaintext tokens: migrated into accounts
  (`accounts.md`).

Changed on the way:

- Code moves under areas: shared pieces to `lib/core/`, the catalog mirror to
  `lib/datasets/`, everything else to `lib/plan/`; pages under `app/plan/`,
  routes under `/api/plan/`.
- `datasets` leaves planning. It becomes the datasets area's table and holds
  only what the catalog says (title, publisher, URL, coverage start, deprecated,
  first and last seen).
- The link from a dataset to its source (`source_id`, `linked_by`, `linked_at`,
  today columns of `datasets`) moves to a table plan owns. Plan may then be
  absent or wrong without touching the dataset record.
- Plan's tables take a `plan_` prefix (`plan_source`, `plan_issue`,
  `plan_signal`, `plan_company`, `plan_alias`, `plan_territory`, `plan_event`),
  so the database reads by area as more areas add tables.
- The sync splits along the same line: the catalog mirror belongs to datasets;
  mirroring issues, making stub sources, linking territories and recomputing
  status and search text belong to plan and run after it.
- Every operation has an entry naming its permission, which the adapters check;
  a write takes the account as its author, and the sync's author becomes a job
  account.

gosplan has no tests. Tests of its rules are written as each piece is moved:
status derivation, merge and tombstones, stub handling, search text, signal
moves.

## From zavod UI

zavod UI (`opensanctions/ui`, about 1,500 lines of app code) has the behaviour
kontrol needs but not the structure. Nothing is copied wholesale; reviews and
positions are written new as operations and screens, taking from it:

- the queries of `lib/db.ts`: review stats per dataset over the latest version,
  the review list with search, a review with its related entities, saving a
  review as a new row version, the next review to do, the position list with
  filters, updating a position as a new row version;
- the runtime check of zavod's table columns;
- the CodeMirror setup (`lib/codemirror.ts`, `ExtractionView.tsx`): YAML editing
  against the review's JSON schema, find-in-source on a selected value, the
  translation tooltip (`lib/translate.ts`);
- the source views by MIME type (`SourceView.tsx`) and the related-entity
  preview iframe;
- the position topic model and its key handling (`PositionTaggerRow.tsx`);
- what its three test files assert, as tests of the new operations.

Left behind: its routes under `/api`, its Jest setup, its IAP code (gosplan's is
used), its styles.

## Before code is published

gosplan was written in a private repository. Before its code enters the public
one, read it for anything internal: names of private repositories, customer
names in examples, comments, fixtures and `openapi.md`. Examples become invented
ones.

The HubSpot portal id is known to be one such value: it is a constant in
gosplan's `lib/constants.ts`, used to link a company to its HubSpot page. In
kontrol it is a setting, `HUBSPOT_PORTAL_ID`, held with the HubSpot key in the
secret store; without it, companies show without a link. The value never
appears in the repository, its history, tests or examples.

## Removed once kontrol has taken over

The deployed side of this list, and what is kept, is in `deploy.md`.

In `opensanctions`:

- `ui/`, `.github/workflows/build-ui.yml` and `ui-deps-refresh.yml`, its
  dependabot entries;
- mentions of the review UI in `zavod/docs` and the root `AGENTS.md` are pointed
  at kontrol.

In `operations`:

- `gosplan/` and its build workflow;
- `tf/intranet/gosplan.tf`, `zavod_ui.tf` and their load balancer rules, with
  redirects from plan.opensanctions.org and review.opensanctions.org kept;
- the gosplan database, dumped and dropped at the same time (`roadmap.md`).

## Open

- Which further gosplan rules deserve a test before they move.

## Verification

- With kontrol on a clone of gosplan's database, each workflow in gosplan's
  `openapi.md` (request intake, catalog linking, splitting and correcting,
  prioritisation) gives the same result as in gosplan.
- Each of zavod UI's flows (review a dataset end to end, categorise positions)
  works in kontrol against the same database, and the rows it writes are read
  correctly by a crawler run.
- `rg` over `kontrol/` for the names found in the publication read returns
  nothing.
