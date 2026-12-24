<!-- BEGIN:nextjs-agent-rules -->

## This is NOT the Next.js you know

This version has breaking changes — APIs, conventions, and file structure may all differ from your training data. Read the relevant guide in `node_modules/next/dist/docs/` (resolved from this file's directory; in monorepos the `next` package may not be visible from the repo root) before writing any code. Heed deprecation notices.

This block is written and re-added by `next dev` — verify at `node_modules/next/dist/server/lib/generate-agent-files.js`. Removing it from a diff only re-creates the uncommitted change; committing it with your work keeps the tree clean.

<!-- END:nextjs-agent-rules -->

These rules say how new code is written. Existing code that departs from them is pointed out, not refactored, unless the task asks for it.

The reasons behind them are in [DESIGN.md](DESIGN.md); read it before changing how areas, operations, accounts or the databases work.

## Architecture

- Every operation is a `lib/` function taking schema-parsed input and returning a schema type; route handlers and server actions only adapt it, and every read or write the UI makes is also an API endpoint.
- A page calls its read operation in-process, never over HTTP. A client component never fetches kontrol; it calls a server action. Render in Server Components and use client components only for interactivity.
- Input is parsed by the area's zod schema in the adapter; every other rule lives in the operation, including what an id means: an operation resolves it and throws `NotFoundError` itself, never returning null for an adapter to interpret. An operation refuses by throwing an `ApiError` with a sentence: a server action returns the sentence as `{ error }`, a route answers with it and its status, and a page turns a `NotFoundError` into the 404 page through `found`.
- A permission (`lib/core/authz.ts`) is written once, in the operation's entry in its area's `openapi.ts` (`lib/core/operations.ts` for accounts). Entry points pass that entry and never a permission: a route `endpoint(ops.listSources, …)`, a server action `act(ops.createSignal, …)` or `ask(…)` with the entry of the API operation it stands for. A page opens through `pageAccess('<resource>')`. Operations themselves check nothing, so scripts and the sync call them freely. Run `npm run check-openapi` and `npm run check-access`. A control that writes takes the page's `locked` hint and shows itself disabled through `Locked`.
- An operation has one name, its id: the key of its entry and the name of the `lib/` function that does it. An id is a verb and what it acts on: `list` returns many and `get` one, `lookup` matches free text, `create`, `update` and `delete` act on a thing with its own id, `add` and `remove` on what a source holds, and `set` replaces a single link. `npm run check-openapi` refuses a route that does not call the function of its operation.
- A client component never reaches the settings or a database: what it imports from `lib/` is pure, and `npm run check-areas` follows its imports to refuse `lib/core/settings`, `db` and `zavod`. A `'use server'` file, whatever its name, exports only actions that run through `act` or `ask`.
- Two doors: a UI path accepts only the IAP sign-in, an `/api` path only a bearer secret. Both resolve to an account, and an operation cannot tell which was used.
- Code lives in areas under `lib/`, with matching `app/<area>/` pages and `app/api/<area>/` routes. `lib/core` imports no area, `lib/datasets` only `core`, and every other area only `core` and `datasets`, never another area; run `npm run check-areas`. A dataset's name is the only thing areas share.
- Each area keeps its own `schemas.ts` and `openapi.ts`; `lib/operations.ts` composes them.
- Two databases: kontrol's own (`getDb`), changed only through the migrations in `migrations/`, and zavod's (`getZavodDb`), which positions and reviews read and write and which may be unavailable. A caller names the tables it uses, `getZavodDb('position')`, and only those are checked; add a table of zavod's to `ZavodDatabase` and `EXPECTED` in `lib/core/zavod.ts` and to `test/zavod.sql`.
- Words: a **source** is a publication planning tracks, never a crawler's input; a **dataset** is the pipeline thing with a name and a `.yml`; a **signal** is one customer's request for a source, and a **customer** a company with at least one; a **stub** is a source the sync made for a catalogued dataset that nobody has merged or confirmed; a **position** is an office whose holders may be PEPs.

## State

- The server holds the data. A page reads from its URL and renders; a write is a server action through `act`, which revalidates, and the page renders again. No client copy of server data, no context, no store, no browser storage.
- The URL holds the view: search, filters, sort, paging, and the selected item where it is worth linking. A page parses it with the area's zod list query, so the URL is the API query, and builds every link with `viewHref` (`lib/core/view.ts`). A default is left out, so the bare path is the default view. Lists page by `offset` and `limit`. The URL never holds an error or any other passing state.
- The view changes by `<Link>` or `next/form`. The one router call is `useUrlQuery`, the search box, which replaces the URL as you type.
- Local state holds only what dies with the control: an open dialog or menu, a form's draft, an action's pending and error. It resets by unmounting or by `key`. A dialog opens from local state, `{open && <…Dialog onHide />}`, unless it must be linkable.
- No effects: derive values in render and react in event handlers. The one exception is `useWindowKeys`, for page-wide shortcuts. `PositionsTable` is the one component that shows a change before its save returns; its docstring says how.
- `npm run lint` refuses `useEffect` and `router.push` under `app/` and `components/`; an exception is an `eslint-disable-next-line` with its reason at the line.

## Design system

The reasoning behind each rule is in the comments of `styles/variables.scss`.

- Bootstrap is the design system; kontrol re-points it and does not build beside it. A design value is a token in `styles/variables.scss`, assigned to the Bootstrap variable that carries it before Bootstrap's variables import, so stock classes and react-bootstrap components are already right. Reach in this order: a utility or component, a Bootstrap variable (`node_modules/bootstrap/scss/_variables.scss`), a shared part, and only then a class.
  - The tokens behind Bootstrap's classes: `text-body-secondary` is `$fg-muted`, `text-body-tertiary` is `$fg-subtle`, `bg-body-tertiary` is `$bg-muted`, `bg-body-secondary` is `$bg-inset`, `small` is `$font-size-sm`, `font-monospace` is the code font, `table-active` is the selected row, `bg-*-subtle` with `text-*` is a status pill, a plain `badge` class is the quiet grey pill (react-bootstrap's `Badge` without `bg` is the primary fill), and `<kbd>` is a key. Cards, badges, dialogs, menus, alerts, form labels and input groups are themed in `variables.scss` and `globals.scss`.
- Tokens are named for what they are for (`$fg-muted`, `$border`), in px and converted with `px-to-rem`; colours come only from the ramps in `styles/_palette.scss`. A missing value becomes a token, never a ramp step or a literal, also in a `style` prop. Run `npm run check-styles`; a line ending in `// literal: <reason>` is an accepted exception, and the reason is required.
- Density is derived, not set.
  - Density comes from fixed heights (28px controls and rows, 40px bars, 36px panel headers); padding is derived from them with `fill-height`, never set by hand.
  - Spacing follows the 4px grid, which is Bootstrap's spacer scale: 4px inside controls (`1`), 8px between controls (`2`), 12px panel padding (`3`), 16px page gutter (`4`), 24px between sections (`5`), 32px only in empty states (`6`).
- A CSS module holds layout only: what Bootstrap has no notion of, such as a grid, a fixed height, nav links, tabs and chips. No screen styles a value. A module adjusts a Bootstrap component through its `--bs-*` properties and does not redraw it.
- Screens are composed in the page file from parts. `components/` and `styles/` hold the shared ones (`Toolbar`, `FilterBar`, `Frame`, `DataTable`, `Pager`, `Dialog` and the rest); an area's own go in `components/<area>/` and `styles/<area>/`, and `components/accounts/` imports only `lib/core`. A pattern becomes a shared part when a third place needs it.
- A status is a word in its status colour (`text-success`, `text-warning`, …), never colour alone; a table whose point is the mix of statuses may tint each row with the status's `table-*` class. Nothing casts a shadow at rest, and nothing is larger than the view's one title.

## Tests

- A test states one rule of a function or module and may assert several facts about it. Its name is the rule in one clause; a fact the name does not carry gets a one-line comment above its assertion.
- Cases that differ by input are rows of one `test.for`, each an object told apart by its `id`, under the title `'<rule>: $id'`. A new case is a row in the test of its rule; a new `test` is a new rule.
- Tests are flat `test(…)` calls without `describe`, one file beside the module or component it tests.
- An operation is tested against the database through `test/fixtures.ts`, calling the `lib/` function with input parsed by its schema. A pure helper is tested by a table. A rule is tested once, where it is enforced.
- Nothing in a test says how the code came to be: no history, no bug it once had.

<!-- BEGIN:nextjs-agent-upgrade -->

## Next.js upgrade reminders

Upgrade reminders emitted by this project's installed Next.js CLI during `next dev` or `next build` are part of the `experimental.agentUpgrade` workflow. Follow these reminders' instructions while respecting user instructions declining upgrades.

<!-- END:nextjs-agent-upgrade -->
