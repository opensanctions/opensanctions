# kontrol

Management interface for the OpenSanctions data pipeline. Today it covers dataset inclusion planning: which sources
exist or are wanted, which customers asked for them, and where each one stands.

## Setup

```sh
npm install
createdb kontrol            # local default KONTROL_DATABASE_URL is postgresql://localhost/kontrol
npm run migrate
npm run account -- create you@example.org viewer,plan-editor,admin
```

### Starting from gosplan

kontrol continues gosplan's database. `clone` copies a gosplan database into kontrol's and brings it up to kontrol's
schema; gosplan's is only read.

```sh
npm run clone -- postgresql://…/gosplan postgresql://localhost/kontrol
npm run clone -- postgresql://…/gosplan postgresql://localhost/kontrol --replace   # again, later
```

With `--replace`, everything in the kontrol database is replaced by gosplan's current state, so nothing may have been
planned in kontrol in between. Accounts are the exception: those kontrol already had keep their roles, secrets and
disabled flags, and people or jobs added in kontrol are kept. A gosplan API token keeps working as its owner's secret
until they rotate it.

## Accounts

Every caller is an account: a **user**, made on first sign-in as a `viewer`, or a **job**, made by an admin.
An account holds roles and at most one API secret, which is stored only as its digest and shown once, when it is
made. Users make or replace theirs on the Account page (`/account`, via the avatar) or with `POST /api/me/rotate`.

What an account may do is the union of what its roles grant (`lib/core/authz.ts`), read on every request:

| Role | Grants |
| --- | --- |
| `viewer` | read everything except accounts |
| `plan-editor` | write planning: sources, links, signals, aliases, territories, merges, the sync, HubSpot company lookup |
| `position-editor` | write positions: the PEP decision, scope and roles |
| `review-editor` | write reviews: correct and accept extraction results |
| `admin` | everything, including accounts |

The editor roles only write, so most accounts hold `viewer` beside them. The permission an operation needs is
written once, in its entry in the area's `openapi.ts`; its API route and any server action standing for it pass that
entry and refuse an account without the permission, and `npm run check-access` fails on a page or server action
that checks nothing. A refusal over the API is a 403; a page the account may not read says so, and
a control it may not use is shown disabled with the role it needs.

Admins manage accounts on `/accounts` or through `/api/accounts`: create a job, change roles, disable or enable.
An admin replaces a job's secret but can only revoke a user's, so nobody holds a secret that acts as someone else.
A job cannot be an admin or replace its own secret, and the last enabled admin cannot be demoted or disabled.
Accounts are never deleted: they are the authors of history.

```sh
npm run account -- grant you@example.org viewer,admin   # nobody is an admin until an operator says so
npm run account -- create --job crawler viewer          # prints the job's secret
npm run account -- rotate crawler                       # prints a new one
```

## Run

```sh
KONTROL_DEV_USER=you@example.org npm run dev
```

Environment, all read in `lib/settings.ts`:

- `KONTROL_DATABASE_URL`: PostgreSQL connection string (default `postgresql://localhost/kontrol`).
- `ZAVOD_DATABASE_URI` (optional): PostgreSQL connection string of zavod's database, where positions live. kontrol
  reads and writes zavod's tables there and owns none of them; on first use it checks that they have the columns
  it expects. Without the setting, or when the check fails, positions answer 503 and everything else works.
- `GITHUB_TOKEN` (optional): raises the GitHub rate limit for reading `opensanctions/crawler-planning`; the
  sync reads it anonymously otherwise.
- `KONTROL_IAP_AUDIENCE`: the IAP backend service audience (`/projects/<number>/global/backendServices/<id>`) the UI
  checks the `x-goog-iap-jwt-assertion` header against.
- `KONTROL_DEV_USER` (development only): email of the user the UI acts as when there is no IAP header.
- `DEV_ORIGINS` (development only): comma-separated hosts, besides the one the dev server is bound to, that may open it, such as the name another machine reaches it by.
- `HUBSPOT_API_KEY` (optional): HubSpot private app token, needed for company lookup and for signals on companies that aren't cached yet.
- `HUBSPOT_PORTAL_ID` (optional): id of the HubSpot portal; customer pages link to the company's HubSpot record
  when it is set.

## Layout

Code is divided into areas, and `npm run check-areas` keeps their imports apart:

- `lib/core/`: database, authentication, the route and action adapters, errors, shared schema helpers, the OpenAPI
  builder. Imports no area.
- `lib/datasets/`: the mirror of the catalogs. Imports only `core`.
- `lib/plan/`: sources, links, signals, customers and the sync. Imports `core` and `datasets`.
- `lib/positions/`: positions in zavod's database and how they are categorised. Imports only `core`.
- `lib/operations.ts` composes the areas' API operations.

Pages and API routes follow the same names: `app/plan/…` with `/api/plan/…`, `app/positions` with
`/api/positions/…`, and `/api/datasets/…`.

## Tests

```sh
npm test
```

The tests run operations against a real PostgreSQL: each run creates a database on the server named by
`KONTROL_TEST_DATABASE_URL` (default `postgresql://localhost/postgres`), migrates it from empty and drops it at the
end. The same database stands in for zavod's, with zavod's tables from `test/zavod.sql`; update that copy when
zavod's migrations change a table kontrol uses. Calls to the catalogs, GitHub, HubSpot and the territory list are stubbed.

## Deployment

This is the deployment being set up; `.github/workflows/build-kontrol.yml` builds the image but does not deploy yet.

kontrol runs on Cloud Run in two environments, test and prod. One image serves both: it runs the app by default, and
the jobs as `node scripts/migrate.ts` and `node scripts/sync.ts`, since it carries no npm. UI paths sit behind Google
IAP; `/api/` is routed to a backend without IAP, where requests need a bearer token.

The workflow builds the image to Google Artifact Registry and deploys it. `kontrol-test` and `kontrol-prod` are
GitHub environments, and Google trusts a run by the environment its deploy job declares, with no stored credential.
`kontrol-prod` accepts only `main`; `kontrol-test` accepts any branch of this repository, never a fork.

- Merging to `main` deploys test, then the same image to prod.
- A branch goes to test with `gh workflow run build-kontrol.yml --ref <branch>`, or with the `deploy-test` label on
  its pull request.
- The image is rebuilt and deployed daily, so base image fixes arrive without a commit.

Each rollout runs `migrate` before the new version serves, so a failed migration leaves the old version running, and
one that fails on test never reaches prod. `sync` runs hourly.

The test database is shared and disposable. A branch that adds a migration keeps `main` from deploying to test until
it is merged or the test database is reset.

## API spec

All `/api/*` routes require `Authorization: Bearer <secret>`. A user's secret stops working while they haven't
signed in to the UI for over two weeks, so leaving the IAP group retires it; signing in again revives it. A job's
secret works until the job is disabled. The OpenAPI 3.1 spec is served at
`GET /api/openapi`; its endpoint descriptions come from each area's `openapi.ts` and zod schemas (`lib/plan/`, `lib/datasets/`),
and its introduction from `openapi.md`. `npm run check-openapi` fails if a route is missing from the spec, the
spec lists an operation without a route, or a route passes `endpoint` an entry other than its own.

## Styles

The UI uses Bootstrap compiled from Sass, themed with the OpenSanctions Tools design system. Every value lives as a
named token or mixin in `styles/variables.scss`; modules and `style` props only reference them. `npm run
check-styles` fails on literal colours, lengths and font weights anywhere else; a line ending in
`// literal: <reason>` is an accepted exception.

## Sync

```sh
curl -X POST -H "Authorization: Bearer $KONTROL_SECRET" http://localhost:3000/api/plan/sync
# or, without the server:
npm run sync
```

This mirrors the source datasets of the OpenSanctions and KYB catalogs and all
crawler-planning issues into the database. Every dataset or issue without a
source gets a new source, attributed to the job account `sync`; sources
created for datasets are stubs. Existing links are never changed. Finally, every source's status is recomputed.

## Sources API

- `GET /api/plan/sources?status=&label=&territory=&q=&stub=&sort=`: list sources, most requested first, with `limit` and
  `offset`; repeat `label` or `territory` to match any of several; `sort` is `name`, `signals`, `published` or
  `updated`, with `-` for descending.
- `GET /api/plan/sources/{id}`: one source with everything linked to it and its history.
- `GET /api/plan/sources/lookup?q=...`: fuzzy search over each source's search text.
- `GET /api/plan/sources/{id}/similar`: other sources with similar search text, as merge candidates.
- `POST /api/plan/sources/{id}/aliases` with `{"alias": "..."}`: add an externally seen name to a source.
- `DELETE /api/plan/sources/{id}/aliases?alias=...`: remove an alias.
- `POST /api/plan/sources/{id}/territories` with `{"code": "de"}`, `DELETE /api/plan/sources/{id}/territories/{code}`: link or
  unlink a territory; the publisher country of a linked dataset can't be unlinked.
- `POST /api/plan/sources/{id}/merge` with `{"sources": [ids]}`: merge sources into this one, leaving tombstones.
- `POST /api/plan/sources/{id}/confirm`: mark a stub as a source in its own right.
- `POST /api/plan/sources` with `{"name": "..."}`: create a source.
- `PATCH /api/plan/sources/{id}` with `{"name": "..."}`: rename a source.
- `GET /api/plan/datasets/{name}/source`: the source a dataset is linked to.
- `GET /api/plan/issues/{number}`: an issue with the source it is linked to.
- `GET /api/datasets/{name}`: what the catalog says about a dataset.
- `PUT /api/plan/datasets/{name}/source`, `PUT /api/plan/issues/{number}/source` with `{"source": id}`: move a dataset or
  issue to another source; the target stops being a stub.

- `GET /api/plan/companies/lookup?q=...`: search HubSpot companies by name; results are cached. Needs `plan-editor`.
- `POST /api/plan/signals` with `{"source": id, "company": "<hubspot id>", "note"?: "...", "url"?: "...", "requested_on"?:
  "YYYY-MM-DD"}`: record that a customer asked for a source (`requested_on` defaults to today; `url` is where they
  asked, e.g. a HubSpot ticket).
- `PATCH /api/plan/signals/{id}` with any of `source`, `company`, `note`, `url` (null clears either), `requested_on`:
  correct a signal.
- `DELETE /api/plan/signals/{id}`: remove a signal.
- `GET /api/plan/signals?url=&company=&since=`: list signals, newest request first, with `limit` and `offset`.
- `GET /api/plan/customers`: every company with signals, and its signals, from cached company details.
- `GET /api/plan/customers/{id}`: one company's signals, with each source's datasets and issues.

A split is a new source plus moves and signal corrections. Endpoints given the id of a merged-away source act on the source it was merged into.

## Positions API

Positions are rows of zavod's `position` table: crawlers enrol them and read back how they are categorised. A change
never edits a row; it retires the current version and adds a new one under the account's name.

- `GET /api/positions?q=&dataset=&country=&is_pep=`: list positions, most recently found first, with `limit` (up
  to 1000) and `offset`; `q` is part of the caption or one exact entity id, `is_pep` is `true`, `false` or `null`
  for undecided.
- `GET /api/positions/facets`: how many positions there are per dataset, country and PEP decision.
- `GET /api/positions/{entity_id}`: one position.
- `PATCH /api/positions/{entity_id}` with any of `is_pep` (`true`, `false`, `null`), `add` and `remove` (lists of
  topics): change the categorisation. Only what is named changes. A position has one scope at most
  (`gov.national`, `gov.state`, `gov.muni`, `gov.igo`), so adding one replaces the one it had. Topics outside the
  scopes and roles of `lib/positions/topics.ts` are kept and cannot be changed. Needs `position-editor`.
