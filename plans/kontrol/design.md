---
description: Design of kontrol's interface — the OpenSanctions Tools design system taken from EveryPolitician's admin, the shared parts, the screens of each area, the rule for adopting mockup features, and the test stack
date: 2026-12-22
tags: [kontrol, design-system, bootstrap, sass, ui, screens, vitest]
---

# Design

kontrol's interface is built on the "OpenSanctions Tools" design system as
EveryPolitician's admin implements it: Sass tokens that re-point Bootstrap, and
small parts composed in the page file.

## Sources, in order of authority

1. **Tokens and rules** — `everypolitician/site/styles/{_palette,_fonts,_units}.scss`,
   `styles/admin/variables.scss`, `styles/admin/globals.scss`, and the "Styling"
   and "Admin" sections of `everypolitician/site/AGENTS.md`. These decide every
   colour, size, height, spacing and weight.
2. **EP admin parts** — `everypolitician/site/components/admin/` with their
   `styles/admin/*.module.scss`. These decide how a bar, table, pager, search box,
   menu, dialog or tab strip is built.
3. **Mockups** — https://claude.ai/artifact/98epX5F3HjYqLxSF3LmwmH (canvas "zavod
   review UI": Positions, Reviews, Dataset, Entry and variants). These decide only
   what goes where on a screen. Their inline px values, `os-*` classes and helmet
   CSS are not copied; where a mockup disagrees with a token or rule, the token
   wins.

Only EP's admin side is taken; nothing from its public site. gosplan uses an
earlier edition of the same system; its styles and components are not carried
over, and its screens are rebuilt from the EP parts.

## Foundation

- `_palette.scss`, `_fonts.scss`, `_units.scss`, `variables.scss`,
  `globals.scss` copied once into `kontrol/styles/`. They are kontrol's own from
  then on; drift from EP is accepted. The layout-token section starts with only
  the tokens a kontrol screen uses.
- Bootstrap is compiled from Sass, so the variables reach it; Mona Sans and
  Monaspace come from assets.opensanctions.org with EP's `FontPreload`.
- `sassOptions.charset: false` in the Next config (the BOM that breaks
  Turbopack).
- `scripts/check-styles` fails on a literal colour, length or font weight outside
  the token files; a line ending in `// literal: <reason>` is the exception. It
  blocks CI from the first commit.
- `kontrol/AGENTS.md` carries the styling rules, adapted from EP's.

## Shell and parts

Ported from EP into `kontrol/components/` as a screen first needs them, each
with its module and its test where EP has one; a part EP has and kontrol does
not yet (`DetailTabs`, `Combobox`, `DeleteButton`) arrives with the screen that
uses it. An area's own parts live in `components/<area>/`.

- Shell: `AppShell`, `AppBar`, `NavLink`. The bar reads "kontrol"; it holds a
  **Planning** menu (Sources, Customers, Linking queue with its count of
  unlinked datasets, Delivered requests), links Positions and Accounts for
  accounts that may read them, later Reviews and Datasets, and shows the
  signed-in account as an avatar linking to `/account`.
- View chrome: `Toolbar` (its breadcrumb starts at the area, e.g. "Planning /
  Sources"), `FilterBar`, `Frame`, `DataTable`, `SortHeader`, `Pager`,
  `SideNav`, `SearchInput`, `ListSearch`, `EmptyState`, `Notice`, `NoAccess`.
- Filters and input: `FilterMenu`, `FilterPill`, `TerritoryFilterMenu`,
  `Fields`, `CopyField`.
- Dialogs and writes: `Dialog`, `ConfirmDialog`, `Locked`.
- Values: `Code`, `Stamp`, `Num`, `Missing`, `Hint`; `plan/SourceStatus` for a
  source's status; `formatCount`, `formatDay`, `formatTime` in
  `lib/core/format.ts`.

EP's composition rules come along: screens are composed in the page file from
small parts, props are values, an absent value is always `Missing`, every dialog
is a `Dialog`. A write is a server action through `act`, which checks the
permission and returns `{error}` for the control that called it to show.

## Screens

Reviews

1. **Index** (`/reviews`) — `Toolbar`, table in a `Frame`: dataset, To review,
   Accepted, Total. A filter box narrows the loaded rows in the browser.
2. **Dataset list** (`/reviews/[dataset]`) — breadcrumb in the `Toolbar` with the
   dataset's counts, search (`?q=`), table with `Code` keys, `Stamp` dates and
   status as a word.
3. **Review entry** (`/reviews/[dataset]/[key]`) — breadcrumb with the review's
   state (accepted or not, modified at and by); the source document and the
   extraction as two panels with tab strips in the header; the action strip
   (Reset, Accepted, Save, Skip, Accept) as a footer bar with shortcuts shown as
   `kbd`; "n lines changed from the original". CodeMirror takes its font, sizes
   and line colours from the tokens. The related-entity preview stays an iframe
   of the website.

Positions

4. **Positions** (`/positions`) — search and filters in a `FilterBar` under
   the `Toolbar`, a table filling the view with one column per scope and role,
   the selected row's bar under it (entity ID, first and last seen, modified;
   the table has no date columns), `Pager` in the frame's foot. An unset toggle
   is quiet text, boxed only in the hovered and selected row; a set one is
   filled. Shortcuts: `j`/`k` beside the arrows, `/` for search, `?` for a help
   `Dialog`, Enter opens the Wikidata item or else OpenSanctions, a key for
   each of the fifteen scopes and roles. One tri-state PEP control (pending,
   PEP, not PEP; `X` and `U`).

Planning (gosplan's screens, same content, rebuilt on the parts)

5. **Sources** (`/plan/sources`) — the list with its status, label and territory
   filters, sorting and search. The status side nav stays, as a kontrol-own part.
   Sync sits on this screen's toolbar.
6. **Source** (`/plan/sources/[id]`) — datasets, issues, signals, aliases,
   territories, similar sources, history; merge and confirm.
7. **Customers** (`/plan/customers`, `/plan/customers/[id]`).
8. **Linking queue** (`/plan/unlinked`) and **Delivered** (`/plan/delivered`).

Accounts

9. **Account** (`/account`) and **Accounts** (`/accounts`); see `accounts.md`.

## Rule for mockup features

A mockup feature is built with its screen when the browser can do it with what
the screen's operation already returns: hotkeys, controls over existing fields,
values shown in a new place. It waits when it needs a new or wider operation:

- Start review, from the index and the dataset list (a `next` without a cursor).

The count left to review on the entry screen is built: it is the dataset's `todo`
from the counts operation.

The dataset list's To review / Accepted filter is in the list operation, and the
Extraction column is rendered from the `extracted_data` each row carries
(`reviews.md`).

## Tests

- Vitest with jsdom and Testing Library from the first commit, after EP's
  `vitest.config.ts` and `vitest.setup.ts`.
- Behaviour a user sees; mocks only at system boundaries.
- Parts keep EP's tests. Screens get tests for their client behaviour: the
  index's filter box, the entry's changed-lines count and action strip, and on
  Positions the key map, row movement and the PEP control's three states.
- Server pages that only query and render are not unit tested; no runner renders
  async Server Components.

## Risks

- **Positions carries the most new behaviour.** Each key is checked against the
  browser's own shortcuts and the search field's focus.
- **Full-height screens.** Entry and Positions fill the viewport with internal
  scroll; EP's shell scrolls `main` as a whole. Both need a layout module of
  their own on top of the shell.
- **CodeMirror and the iframe** sit outside Bootstrap's reach: the editor is
  themed by hand from tokens, the iframe not at all.

## Verification

- `npm run lint`, `npm test`, `npm run check-styles`, `npm run build`.
- The dev server bound to the Tailscale address, against both databases. On each
  screen: search, open, edit, save, accept and continue, skip, reset; on
  Positions select a row, cycle PEP through its three states, toggle each scope
  and role by mouse and by key, open the help dialog, page; on planning, the
  intake and linking workflows of gosplan's `openapi.md`.
- Screenshots of each screen to `/Users/pudo/tmp/kontrol/`, beside the same
  screen in zavod UI or gosplan.
