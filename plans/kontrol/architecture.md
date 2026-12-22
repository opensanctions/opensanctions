---
description: Architecture of kontrol — one operations layer that UI and API both call, the adapters over it, the code and API layout by area, the endpoints of each area and the OpenAPI check
date: 2026-12-22
tags: [kontrol, architecture, operations, api, openapi, zod, layout]
---

# Architecture

## The rule

Every piece of functionality is implemented once, as an operation, and described
once, by its entry: path, schemas and the permission it needs. The UI and the API
are two thin ways of calling it, and everything the UI does is also an API
endpoint.

```
page (Server Component) ── pageAccess(resource) ─┐
server action ── act(entry) / ask(entry) ────────┼──▶ operation(input, account) ──▶ Kysely
route handler under /api ── endpoint(entry) ─────┘
```

This is gosplan's architecture (`operations/gosplan/lib/`), and kontrol starts
from its files; see `port.md`.

## Layers

- **Schemas**: one zod schema per input and per returned shape, kept with the
  area. TypeScript types are derived from them; there are no hand-written
  interfaces for data crossing a boundary.
- **Operations**: take parsed input and, when they write, the calling account as
  the author; do the work, return a schema type. An operation is the only place
  a rule of the domain lives, including what an id means: it resolves a
  tombstone, normalises a code and throws `NotFoundError` itself, and never
  returns null for an adapter to interpret. It checks no permission, so scripts
  and the sync call it freely.
- **Entries**: each area's `openapi.ts` names its operations (`ops.listSources`),
  each with method, path, schemas and the one statement of its permission
  (`accounts.md`). Accounts' entries are in `lib/core/operations.ts`.
- **Errors**: an operation refuses by throwing an `ApiError` with a sentence and
  a status. A route answers with both; a server action returns the sentence.
- **Adapters** hold no logic. They parse input with the area's schema, check the
  permission, and call the operation:
  - a page opens through `pageAccess('<resource>')`: read on the resource shows
    it, write unlocks its controls. It parses its URL with the schema and calls
    the read operation in-process, never over HTTP; `found` turns a
    `NotFoundError` into the 404 page;
  - a server action passes `act` or `ask` the entry of the API operation it
    stands for, and runs as the signed-in account. `act` refreshes the pages;
    `ask` does not, for reads and for a write whose caller shows the result;
  - a route handler passes `endpoint` its own entry, and runs as the account the
    secret names.
  No adapter names a permission: it comes from the entry.
- **Client components** never `fetch` kontrol. They call server actions.
- **Validation is server-side and single**: one schema per input, parsed by the
  adapter; every further rule in the operation. Saving a review checks the
  extraction against the review's `extraction_schema` in the operation. The
  editor's check in the browser is early feedback only, using the same function.

## Two doors

- A UI path accepts only an IAP assertion.
- An `/api` path accepts only `Authorization: Bearer <secret>`, and ignores an
  IAP header if one is sent.

Both resolve to an account, and the operation cannot tell which door was used.
The load balancer puts UI paths behind IAP and sends `/api/` to a backend without
it. The API is not rate limited.

## Layout

```
kontrol/
  lib/
    core/        db, accounts, authz, auth, act, endpoint, errors, schema helpers,
                 openapi, format
    datasets/    catalog mirror, read operations by name
    plan/        sources, links, merge, signals, customers, hubspot, github, sync,
                 events
    reviews/     review operations
    positions/   position operations
  app/
    plan/…  datasets/…  reviews/…  positions/…  accounts/…  account/
    api/  plan/…  datasets/…  reviews/…  positions/…  accounts/…  me  openapi
  components/    shared parts (`design.md`)
  styles/
  migrations/
  scripts/       migrate, sync, create-account, check-openapi, check-access,
                 check-areas, check-styles
```

- `lib/plan`, `lib/reviews` and `lib/positions` may import from `lib/core` and
  `lib/datasets`, never from each other. This is the code form of the first rule
  in `domain.md`.
- Each area has its own schemas and its own section of the OpenAPI document; the
  adapters, errors and the route check are shared.
- A new area is a new directory in each of `lib/`, `app/` and `app/api/`, and a
  resource in `authz`. Nothing existing moves.
- Lists keep filters, sorting and paging in the URL; `parse*`/`*Href` pairs build
  and read them.

## Endpoints

Paths are a sketch until each area is built. No path segment starts with an underscore: Next.js
does not route such a folder. Reviews are named as reviews
throughout; "dataset" in a path always means the datasets area.

Reviews

| Operation | Endpoint |
| --- | --- |
| per-dataset counts: reviews in total, to do and accepted | `GET /api/reviews/datasets` |
| list a dataset's reviews, with search, status and sort | `GET /api/reviews/datasets/{dataset}/reviews` |
| read a review with its related entities | `GET /api/reviews/datasets/{dataset}/reviews/{key}` |
| correct or accept a review | `PATCH /api/reviews/datasets/{dataset}/reviews/{key}` |
| next review to do | `GET /api/reviews/datasets/{dataset}/next` |
| translate a text (not built yet) | `POST /api/reviews/translate` |

Positions

| Operation | Endpoint |
| --- | --- |
| list positions, with filters | `GET /api/positions` |
| update a position | `PUT /api/positions/{entityId}` |

Datasets

| Operation | Endpoint |
| --- | --- |
| read a dataset by name: the catalog's facts only | `GET /api/datasets/{name}` |

Plan (gosplan's operations, moved; no compatibility with its old paths)

| Operation | Endpoint |
| --- | --- |
| list, create sources; facets | `GET`, `POST /api/plan/sources`, `GET /api/plan/sources/facets` |
| read, rename a source | `GET`, `PATCH /api/plan/sources/{id}` |
| fuzzy lookup; similar sources | `GET /api/plan/sources/lookup`, `GET /api/plan/sources/{id}/similar` |
| aliases, territories | `POST`, `DELETE /api/plan/sources/{id}/aliases`, `…/territories[/{code}]` |
| merge, confirm | `POST /api/plan/sources/{id}/merge`, `…/confirm` |
| a dataset's source: read, move | `GET`, `PUT /api/plan/datasets/{name}/source` |
| linking queue; delivered | `GET /api/plan/datasets/unlinked`, `…/delivered` |
| a planning issue; move it | `GET /api/plan/issues/{number}`, `PUT …/source` |
| signals | `GET`, `POST /api/plan/signals`, `PATCH`, `DELETE /api/plan/signals/{id}` |
| customers; company lookup | `GET /api/plan/customers[/{id}]`, `GET /api/plan/companies/lookup` |
| run the sync | `POST /api/plan/sync` |

Accounts

| Operation | Endpoint |
| --- | --- |
| read myself; rotate my secret | `GET /api/me`, `POST /api/me/rotate` |
| list, create, change, disable accounts; rotate a job's secret | `/api/accounts…` |

## OpenAPI

- `GET /api/openapi` serves the document built from the zod schemas and each
  area's operation descriptions; its introduction is `openapi.md`.
- `npm run check-openapi` fails when a route is missing from the document, the
  document lists an operation without a route, or a route handler passes
  `endpoint` an entry other than that of its own method and path.
- `npm run check-access` fails when a page does not open through `pageAccess`
  (the home redirect and `/account` are open to every account) or an exported
  server action does not run through `act` or `ask` with an entry.
- A refusal is a sentence: 401 with what to send, 403 naming the account, action
  and resource.

## Open

- Whether translation is a review operation or a core utility; it is listed
  under reviews because only the review editor uses it.

## Verification

- `check-openapi` passes with every route under its area's prefix.
- A test over the OpenAPI document holds that no route answers without an
  account, and that each is refused exactly for the roles lacking its entry's
  permission.
- `check-access` passes, and fails when a server action or page is added
  without its check.
- A lint rule or test fails on an import between `lib/plan`, `lib/reviews` and
  `lib/positions`.
- The browser's network log shows no request to `/api` while using any screen.
