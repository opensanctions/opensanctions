---
description: Plan for kontrol's scaffold stage — bringing gosplan's code into opensanctions/kontrol, putting tests under it, moving it into the area layout, reshaping its tables to accounts, datasets and plan_, and the clone script and CI
date: 2026-12-22
tags: [kontrol, scaffold, gosplan, migrations, vitest, ci, layout]
---

# Scaffold

Stage 1 of `roadmap.md`. It ends with gosplan's function running as kontrol, on
a clone of gosplan's database, in the layout and with the table names
everything later is written against.

It does not include: the EP design, permission checks, account screens, reviews,
positions, deployment. gosplan's own screens and styles come along as a
temporary interface and are replaced in the design track.

## Five steps, each a PR

Each step leaves kontrol running locally with all of gosplan's function.

### 1. Copy

gosplan's working tree, without its git history, into `kontrol/`, changed only
as far as publication and the new name need:

- **Publication read** (`port.md`), before the first commit:
  - `HUBSPOT_PORTAL_ID` becomes a setting; `hubspotCompanyUrl` returns no link
    without it;
  - `scripts/eval-similar.ts` is not copied: it reads the retired memex database;
  - README and `openapi.md` lose "internal", the memex paragraph and any real
    address; examples use `you@example.org`;
  - one more pass by `rg` for customer names and private hostnames over
    everything copied, `openapi.md`'s workflow examples included.
- **Names**: package and image `kontrol`; titles and brand "kontrol"; the image
  label's source is the opensanctions repository.
- **Settings**, read in one file, `lib/settings.ts`:

  | Setting | Was |
  | --- | --- |
  | `KONTROL_DATABASE_URL` (default `postgresql://localhost/kontrol`) | `DATABASE_URL` |
  | `KONTROL_IAP_AUDIENCE` | `IAP_AUDIENCE` |
  | `KONTROL_DEV_USER` | `GOSPLAN_DEV_USER` |
  | `HUBSPOT_API_KEY`, `HUBSPOT_PORTAL_ID` | key only |
  | `GITHUB_TOKEN` | same |

- **CI**: `.github/workflows/build-kontrol.yml`, the `check` job of gosplan's
  workflow (lint, `next typegen`, `tsc`, `check-openapi`, `check-styles`) on
  Node 26, for pushes and PRs touching `kontrol/`. A dependabot entry for
  `/kontrol`.

Review: `diff -r operations/gosplan opensanctions/kontrol` shows only the above.

### 2. Tests

Vitest and a database harness, then tests of gosplan's rules against the code
as copied, so steps 3 and 4 move tested code.

- Stack: `vitest`, `jsdom`, `@testing-library/react`,
  `@testing-library/jest-dom`, `@vitejs/plugin-react`; config after
  `everypolitician/site/vitest.config.ts`. Operation tests run in a node
  environment.
- Harness: tests need a real Postgres (trigram index, generated `tsvector`
  column, advisory lock). `KONTROL_TEST_DATABASE_URL` names a server; the
  harness creates one database per run, migrates it, truncates between tests and
  drops it at the end. CI gets a Postgres service container, as `build-ui.yml`
  has.
- External calls (catalogs, GitHub, HubSpot, territories) are the only mocks,
  fed from small fixtures with invented data.
- One test per rule, cases as rows:

  | Rule | In |
  | --- | --- |
  | a source's status follows its links (five cases, first match wins) | `sync.ts` |
  | the sync makes a stub source for each dataset and issue without one, and never changes an existing link | `sync.ts` |
  | merging moves every link to the survivor and leaves a tombstone | `merge.ts` |
  | a tombstone's id acts on its survivor; only merge rejects it | `merge.ts`, `links.ts` |
  | a stub is cleared by a merge, a move onto it or a confirm, never by a signal | `links.ts`, `merge.ts` |
  | search text is rebuilt from names, titles, publishers, hostnames and aliases | `sync.ts` |
  | lookup and similar rank by that text | `sources.ts` |
  | a publisher country's territory cannot be unlinked | `territories.ts` |
  | every change to a source leaves its event | `events.ts` and callers |
  | a signal's move, change and removal | `signals.ts` |
  | a bearer token resolves its user; an idle one is refused | `auth.ts` |

- The harness also proves the migration chain from empty.

### 3. Area layout

Files move and imports change; behaviour, tables and response bodies do not.
API paths do change, to their final form (`architecture.md`).

| From `lib/` | To |
| --- | --- |
| `api.ts`, `errors.ts`, `iap.ts`, `auth.ts`, `users.ts`, `db.ts`, `format.ts`, `settings.ts` | `lib/core/` |
| `openapi.ts` | `lib/core/openapi.ts` keeps the builder and the `Operation` type; each area exports its operations list |
| `schemas.ts` | helpers (`parse`, `parseQuery`, `parseBody`, limits, timestamps) to `lib/core/schemas.ts`; the rest to `lib/plan/schemas.ts` and `lib/datasets/schemas.ts` |
| `territories.ts` | `territoryNames` to `lib/core/territories.ts`; a source's territories to `lib/plan/territories.ts` |
| `constants.ts` | `DATASET_URL` to `lib/datasets/`; the rest to `lib/plan/` |
| `sync.ts` | `syncCatalogs` to `lib/datasets/sync.ts`; the rest stays `lib/plan/sync.ts`, which calls it first |
| `links.ts` | reading a dataset to `lib/datasets/read.ts`; the rest to `lib/plan/links.ts` |
| `sources.ts`, `sourcesHref.ts`, `merge.ts`, `signals.ts`, `hubspot.ts`, `github.ts`, `events.ts` | `lib/plan/` |

- Pages: everything under `app/` except `account/` and `layout.tsx` moves under
  `app/plan/` (`/plan/sources`, `/plan/sources/[id]`, `/plan/customers`,
  `/plan/unlinked`, `/plan/delivered`); `app/actions.ts` to
  `app/plan/actions.ts`; `/` redirects to `/plan/sources`. gosplan's components
  and styles stay where they are until the design track replaces them.
- Routes: as the plan and datasets tables of `architecture.md`. Reading a
  dataset splits in two: `GET /api/datasets/{name}` answers with the catalog's
  facts, `GET /api/plan/datasets/{name}/source` with the source it is linked to.
- `check-openapi` learns the area prefixes. A new check, `check-areas`, fails on
  an import between sibling areas under `lib/`; both run in CI.
- `kontrol/AGENTS.md`: gosplan's rules, plus the layering and area rules.

### 4. Reshape

Two migrations after gosplan's twelve, and the code that follows them. Table
names become singular, as zavod's and cadre's are.

`0013_account`

- `users` renamed `account`; columns added: `kind`, `name`, `secret`, `roles`,
  `disabled`, `updated_at`; `email` becomes nullable.
- Each row: `kind` user, `name` from the email, `roles` `{viewer,plan-editor}`,
  `secret` the SHA-256 hex digest of `api_token`; then `api_token` is dropped.
- `system@gosplan` becomes `kind` job, `name` `sync`, no email, no secret.
- Constraints: roles never empty; a user has an email, a job has none.
- Foreign keys to `users.id` (`created_by`, `linked_by`, `merged_by`,
  `updated_by`, `actor`) follow the rename.

Code: `lib/core/accounts.ts` in place of `users.ts`; bearer authentication looks
a secret up by its digest and refuses a disabled account; the idle rule applies
to users only; IAP sign-in makes a `viewer`, or an `admin` when no account holds
that role; new secrets are `kontrol_…` and shown once. `scripts/create-user.ts`
becomes `scripts/account.ts`: make an account, grant roles, rotate a secret. No
permission is checked yet; that is the accounts track.

`0014_areas`

- Renames: `datasets` to `dataset`, and `sources`, `issues`, `signals`,
  `companies`, `aliases`, `territories`, `events` to `plan_source`,
  `plan_issue`, `plan_signal`, `plan_company`, `plan_alias`, `plan_territory`,
  `plan_event`. Indexes, constraints and sequences are renamed to match.
- New `plan_dataset_link` (`dataset` text primary key, `source_id`, `linked_by`,
  `linked_at`), filled from `datasets`; those three columns are then dropped
  from `dataset`.
- `plan_dataset_link.dataset` is a name, with no foreign key to `dataset`: plan
  may link a dataset the catalog does not hold (`domain.md`, rule 3).

Code: table types in `lib/core/db.ts`; every query that joined a dataset to its
source goes through the link table (`sources.ts`, `links.ts`, `signals.ts`, the
status and search-text SQL in `plan/sync.ts`); `lib/datasets/` no longer knows
sources exist.

Both migrations get a test on a database seeded in gosplan's shape: counts
equal before and after, every dataset keeps its source, a token made before
still authenticates.

### 5. Clone and image

- `scripts/clone.ts <gosplan-url> <kontrol-url>`: dump the first, restore into
  the second, migrate; if the second already held accounts, carry them over as
  `database.md` says. gosplan's connection is opened read-only.
- Dockerfile from gosplan's; the `docker` job in `build-kontrol.yml` builds the
  image on `main` and pushes it to ghcr, as `build-ui.yml` does for zavod UI.
  No deployment; that is stage 3.
- `kontrol/README.md`: setup, the two scripts, settings, the checks.

## Order and parallelism

1 then 2 strictly. 3 and 4 both need 2; 3 before 4, since 4's code changes land
in the moved files. 5 needs 4. Within step 2 the tests can be written in
parallel, one per rule.

## What is needed from outside

- A dump of gosplan's prod database, to prove steps 4 and 5 on real data. It
  holds customer names, so it stays on the machine it is restored on and never
  in the repository or CI.
- A local Postgres for the test harness (`brew services start postgresql@19`).
- The go-ahead for the new dev dependencies of step 2. Everything else in
  `package.json` is what gosplan already has.

## Risks

- **Something internal slips into the public repository.** The read is done on
  the copy before its first commit, and the first PR is reviewed for exactly
  that.
- **Renaming under generated columns and expression indexes.** `search_terms`
  and the trigram index depend on `sources`; Postgres carries them through a
  rename, and the migration test on gosplan-shaped data proves it.
- **The split of reading a dataset** changes one response body: agents that read
  a dataset's source from `GET /api/datasets/{name}` must call the plan endpoint.
  It goes into `openapi.md`.
- **Tests written against code about to move** have their imports rewritten in
  step 3; they assert behaviour through operations, so nothing else in them
  changes.

## Verification

After each step: `npm run lint`, `npx tsc --noEmit`, `npm test`,
`npm run check-openapi`, `npm run check-styles`, `npm run build`.

At the end:

- `npm run migrate` on an empty database, then `npm run sync`, gives a working
  kontrol with stubs for every catalogued dataset.
- `scripts/clone.ts` from the prod dump: counts of sources, signals, links,
  aliases, territories and events equal gosplan's; run a second time after
  granting a role, the role is still held.
- With the dev server bound to the Tailscale address, the four workflows of
  `openapi.md` (request intake, catalog linking, splitting and correcting,
  prioritisation) work in the UI and over the API with a token issued by
  gosplan.
- `check-areas` passes, and fails when an import from `lib/plan` is added to
  `lib/datasets`.
- `rg -n "gosplan|GOSPLAN" kontrol/` finds only the clone script, the account
  migration and prose about where the code came from.
