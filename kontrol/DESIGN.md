# Design

Why kontrol is built the way it is. The rules that follow from these decisions are in [AGENTS.md](AGENTS.md); how to
set up, run and operate the app is in [README.md](README.md).

## Areas

kontrol manages the data pipeline from a source someone asks for to a dataset being retired. It keeps the parts of
that as separate areas, so that one can be absent, wrong or replaced without the others noticing, and so that more
can be added beside them.

| Area | Question it answers | Things | Truth lives in | Written by |
| --- | --- | --- | --- | --- |
| **Plan** | What might we publish, and who wants it? | source, planning issue, signal, customer, alias, territory, source history | kontrol's database | people, and the sync |
| **Datasets** | What exists? | dataset | the dataset's `.yml`, published in the catalogs; mirrored here | the sync only |
| **Reviews** | Which extraction results need a human? | review | zavod's database | crawlers, then reviewers |
| **Positions** | Which positions make a PEP? | position | zavod's database | crawlers, then reviewers |
| **Resolver** | Which records are one entity, and who decided? | decision, entity, statement | zavod's database | nomenklatura; kontrol only reads |

Accounts are not an area; they belong to `core`.

A **dataset** is the hub. It is a real unit of the pipeline, identified by its name (`us_ofac_sdn`), and every other
area points at it by that name and at nothing else: a source has zero or more datasets, a review belongs to one, a
position was first seen in one. Three consequences:

- **Areas depend on datasets, never on each other.** Plan does not know reviews exist. Only a page composes across
  areas, by asking each for what it holds under a name.
- **A dataset name is the only key that crosses a boundary**, including the one between the two databases. No
  foreign key crosses, which is why `plan_dataset_link.dataset` is a name and not a reference.
- **A dataset may be known before it is catalogued.** Reviews exist for crawlers that are not published. Plan may
  link, and reviews may count, a name the catalog does not hold.

Where a source stands is not stored as a workflow state. Its status is derived from its links whenever they change
(`openapi.md` gives the rules), so GitHub and the catalogs stay authoritative and kontrol only mirrors them.

### Layout

Code follows the areas, and `npm run check-areas` keeps their imports apart:

- `lib/core/`: both database connections, accounts, authentication and permissions, the route and action adapters,
  errors, shared schema helpers, the OpenAPI builder. Imports no area.
- `lib/datasets/`: the mirror of the catalogs. Imports only `core`.
- `lib/plan/`: sources, links, signals, customers and the sync. Imports `core` and `datasets`.
- `lib/positions/`, `lib/reviews/`: rows of zavod's database and how they are changed. Each imports only `core`.
- `lib/resolver/`: nomenklatura's decisions and statements in zavod's database, read only. Imports only `core`.
- `lib/operations.ts` composes the areas' API operations.

Pages, routes, components and stylesheets carry the same names: `app/<area>/`, `app/api/<area>/`,
`components/<area>/`, `styles/<area>/`. A new area is a new directory in each and a resource in
`lib/core/authz.ts`; nothing existing moves.

## Operations

Every piece of functionality is implemented once, as an operation, and described once, by its entry. The UI and the
API are two thin ways of calling it.

```
page (Server Component) ── pageAccess(resource) ─┐
server action ── act(entry) / ask(entry) ────────┼──▶ operation(input, account) ──▶ Kysely
route handler under /api ── endpoint(entry) ─────┘
```

- **Why once.** The people who use kontrol often work through an agent session that calls the API. If a screen
  could do something the API cannot, or validated differently, the two would drift. So everything a screen reads or
  writes is also an endpoint, and both go through the same function.
- **An entry** in an area's `openapi.ts` names an operation's method, path, schemas and permission. The OpenAPI
  document is built from the entries, a route passes `endpoint` its own entry, and a server action passes `act` or
  `ask` the entry of the operation it stands for. The permission is therefore written in one place, and the
  document cannot say something the route does not do. `check-openapi` and `check-access` hold routes, pages and
  actions to this.
- **Operations check no permission.** The adapter that was called does. Scripts and the sync then call operations
  freely, and an operation stays a function of its input and the database.
- **Every other rule is in the operation**, including what an id means. An operation resolves a merged-away source
  to its survivor, normalises a code and throws `NotFoundError` itself, so no adapter interprets a null and the
  page and the route cannot disagree about what exists.
- **A refusal is a sentence.** An operation throws an `ApiError` with a message a person can act on. A route
  answers with it and its status; a server action returns it for the control that called to show.
- **Validation is single and on the server.** One zod schema per input, parsed by the adapter. Where the browser
  checks early, as the review editor does, it runs the same function the operation runs on save.
- **Pages call in-process, client components call server actions.** Nothing in the browser fetches `/api`, so the
  API's bearer authentication never has to be reconciled with a signed-in session.

## Two doors

A UI path accepts only Google IAP's signed assertion. An `/api` path accepts only `Authorization: Bearer <secret>`
and ignores an IAP header if one is sent. Both resolve to an account, and an operation cannot tell which was used.

Keeping them apart means the load balancer can put IAP in front of the UI and none in front of `/api`, which agents
and jobs could not pass. It also means neither door is a fallback for the other: a browser session cannot be used
to call the API, and a secret opens no page.

## Accounts and permissions

Every caller is an account, and every write is attributed to one.

| | User | Job |
| --- | --- | --- |
| Made | on first IAP sign-in, reading every area; or ahead of it by an operator | by an admin or an operator |
| UI | yes | no |
| API secret | optional; they make and replace it themselves; an admin can only revoke it | always; replaced by an admin, never by the job |
| Ends | disabled by an admin; the secret is suspended when sign-ins stop | disabled by an admin |

- **A secret is stored only as its digest** and shown once, so reading the database yields nothing usable.
- **A user's secret works only while they signed in to the UI within the last 14 days.** IAP membership is managed
  elsewhere; this way leaving the IAP group retires the secret without anyone acting in kontrol. A job has no
  sign-in and is disabled by hand.
- **An admin replaces a job's secret but can only revoke a user's**, or the admin would hold a secret that acts as
  that person. **A job cannot replace its own**, so a leaked secret cannot be used to lock the owner out.
- **Accounts are disabled, never deleted.** They are the authors of source history, and their name is in zavod's
  `modified_by`. For the same reason a job's name must not look like an email or equal the name zavod writes for a
  crawler.

A permission is an action, `read` or `write`, on a whole resource: `plan`, `dataset`, `review`, `position`,
`resolver`, `account`. Roles map to permissions in `lib/core/authz.ts` and nowhere else; an account stores role names, read on
every request, so a change takes effect at once.

- **Editor roles only write.** Reading is two roles: `plan-viewer` for planning, which holds customers, and
  `data-viewer` for reviews, positions and the resolver, so a job that reviews data need not read customers. Both read
  `dataset`, which is only what the catalogs say. A user holds both from their first sign-in; a job holds what
  it is given.
- **`dataset` and `resolver` have no editor role.** Only the sync writes the first, and kontrol only reads the
  second.
- **Reading the wider world can be a write.** Looking up HubSpot companies is a `GET` that needs `plan:write`: it
  calls HubSpot and fills the company cache.
- **Roles are free**: any non-empty set. A page whose area the account cannot read says so, and a control it
  cannot use is shown disabled with the role it needs, so people learn what to ask for. An account that does not
  read planning opens on the first area it reads. Lockout is done by disabling, not by removing the viewer roles.
- **kontrol is never without an enabled admin.** The change that would remove the last one is refused, under a
  lock so two changes cannot do it together. A job never holds `admin`. The first admin is granted by an operator
  with `npm run account`, so signing in first confers nothing.

## Two databases

| | kontrol's database | zavod's database |
| --- | --- | --- |
| Holds | accounts, plan, the dataset mirror | `review`, `review_entity`, `position`; nomenklatura's `resolver` and `statement` |
| Schema owned by | the migrations in `migrations/` | zavod's Alembic chain; nomenklatura for its two |
| kontrol | reads and writes | reads and writes rows, never the schema; only reads nomenklatura's two |
| Connection | `getDb` | `getZavodDb` |

- **Two Kysely instances with separate table types**, so a query cannot name a table of the wrong database.
- **kontrol checks the columns of zavod's tables on first use** and answers 503 when they have moved, or when
  `ZAVOD_DATABASE_URI` is unset. It does not own that schema and cannot migrate it, so the failure is a clear
  sentence and not a broken query. Planning keeps working without zavod's database.
- **An area checks only the tables it uses**, by naming them to `getZavodDb`, so a table that has changed or is
  absent stops its own area and no other. nomenklatura's `resolver` and `statement` are created outside zavod's
  migrations and may not exist at all.
- **A table kontrol only reads is checked for missing columns alone**, and its columns are typed so a write does
  not compile. A column kontrol does not know matters only where a row is copied.
- **zavod's tables are versioned by row.** A change sets `deleted_at` on the live row and inserts a whole new row
  with `modified_at` and `modified_by`. kontrol writes the same way, so a crawler reads kontrol's decisions exactly
  as it read those of the tool before it, and another tool writing the same tables is safe.
- **A write is serialised per row by an advisory lock** taken before the live row is read. Row locks alone would
  let a second writer wait on a row that is superseded by the time it gets it.
- **A change that changes nothing writes no version**, so history holds only decisions.
- **Times in zavod's tables are naive UTC.** kontrol reads them as UTC and copies them between versions in SQL, so
  none passes through a JavaScript date and shifts.
- **kontrol's own database began as a copy of the earlier planning tool's**, which is why the first twelve
  migrations build that tool's tables and later ones rename them by area (`plan_…`, `dataset`, `account`).

### Positions

- **A position has one scope at most** (national, state, municipal, international). The rule is applied when a
  scope is set, which replaces the one it had; rows that already carry several are left alone until then, so no
  mass rewrite of zavod's data was needed.
- **Topics outside the fifteen kontrol shows are kept** through every change and cannot be edited here. zavod's
  topic list is wider than what a person decides on this screen.
- **A change names fields, not a whole row**: `is_pep`, topics to add, topics to remove. Two people working on the
  same position merge field by field, and the screen can show a change before its save returns.

### Reviews

- **A save is checked against the review's own `extraction_schema`**, in the operation. A field the schema does not
  name is refused at any depth, because the schemas crawlers produce leave objects open and the crawler's model
  would drop an unknown field silently: a typo in a field name would otherwise look saved and be lost.
- **The next review is in the caller's own order**, a hash of the account's name and the review's key. Two people
  reviewing one dataset then rarely open the same review, with nothing stored to assign work. Asked without a
  review to come from, it is the first in that order, which is how a walk starts on a screen and over the API.
- **Counts and the next review cover the dataset's latest run only**; a review a crawler no longer produces stays
  readable and writable but is not work to do.
- **A list row never carries the source document**, which can be large; only reading one review does.

### Resolver

- **The canonical ID is picked in kontrol, not in SQL.** The members of an entity come from one recursive query
  over live positive rows; the largest is chosen by `lib/core/nomenklatura.ts`, so the database's collation cannot
  name a different canonical than nomenklatura does. Statements are ordered the same way, for the same reason.
- **Any ID answers with its entity**, and the answer says which ID stands for it. The API never redirects; a page
  does. An ID is known when a decision, live or deleted, mentions it or a statement has it as `entity_id`; one
  joined to nothing is an entity of one.
- **An entity is its ID.** Names are visible only as statements: there is no caption and no search by name, and
  the way in is an ID copied from somewhere else.
- **An entity comes whole, without paging.** Measured on the statement table in December 2026, no entity reaches
  2,048 statements and the most source records in one is 145, so members and statements fit one answer and one
  page.
- **An operation returns rows, not a view.** An entity carries every decision that touches a member, live and
  deleted; which of them form the tree, which keep others apart and which are history is for the reader to say.
- **How an entity reads is worked out apart from the page.** `lib/resolver/display.ts` turns an entity's rows into
  the tree, the decisions against it and its history; the pages lay those out. The tree's parent and child come from
  walking outwards from the canonical ID, since `target` and `source` only order a pair.
- **A selected line is the URL's fragment**, so a link to a record inside an entity needs no parameter and the
  browser does the scrolling. Which lines are open is the reader's and is not in the URL.
- **Suggestions are not decisions.** `no_judgement` rows are left out everywhere but the decisions list, and there
  come only when asked for by name.
- **The decisions list has no total.** It is a window on a large table read by scripts; counting it on every call
  would cost more than the page.

## State

- **The server holds the data.** A page renders from its URL; a write is a server action that revalidates, and the
  page renders again. There is no client copy to go stale, which is what makes a second tool writing the same rows
  harmless.
- **The URL holds the view**, parsed with the same zod schema as the API's list query. A view can then be linked,
  reloaded and reproduced over the API with the same parameters.
- **Local state is only what dies with the control**: an open dialog, a draft, a pending action.
- **One component is optimistic**: `PositionsTable`, because categorising positions is fast keyboard work where
  waiting for each save would break the rhythm. Its docstring says how it keeps order and reverts.

## Interface

- **Bootstrap is the design system, re-pointed.** Design values are tokens in `styles/variables.scss`, assigned to
  the Bootstrap variables that carry them, so stock classes and react-bootstrap components already look right. The
  alternative, a class system beside Bootstrap, had every screen restating the design in its own stylesheet.
- **Density is derived from a few fixed heights**, with padding computed from them, so a control and a row cannot
  drift apart.
- **A stylesheet module holds layout only**, and `npm run check-styles` refuses a literal value outside the token
  files: a missing value has to become a named token and so stays a decision made once.
- **Screens are composed in the page file from small shared parts.** A pattern becomes a shared part when a third
  place needs it, not before.

The reasoning for individual tokens is in the comments of `styles/variables.scss`.
