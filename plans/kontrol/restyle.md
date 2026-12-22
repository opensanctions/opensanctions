---
description: Step plan for kontrol's design track — porting EveryPolitician admin's way of re-pointing Bootstrap through Sass variables, then its shell and parts, then rebuilding the planning screens on them
date: 2026-12-22
tags: [kontrol, design-system, bootstrap, sass, tokens, ui]
---

# Design track: Bootstrap re-pointed, not paralleled

The step plan for track A of `roadmap.md`, as `scaffold.md` is for stage 1. `design.md` stays
the statement of what; this says how and in what order.

All three steps land on the current `kontrol-scaffold` branch, as commits
prefixed `[kontrol]`, each leaving the checks green. No separate branch or PR,
and nothing is pushed until asked.

## Context

Three renderings of the same "OpenSanctions Tools" tokens exist:

| Where | How the tokens reach the screen | Size |
| --- | --- | --- |
| Mockups (`os-tools/bundle.css`) | a parallel class system, `os-btn`, `os-table`, `os-panel`, `os-menu`, `os-kbd` … | 230 lines, no Bootstrap |
| kontrol today (from gosplan) | Bootstrap re-pointed halfway; screens then restate the design in module classes (`.chip`, `.pill`, `.menu`, `.empty`, `.foot`, `.header`, `.sub`, `.num`, `.wrap`, `.status-*`) | 13 modules, ~930 lines, 159 distinct `styles.x` uses, for 7 screens |
| EP admin | Bootstrap re-pointed fully; screens are utilities and react-bootstrap, modules only for what Bootstrap has no notion of | 33 modules, ~880 lines, for ~35 screens and 100 parts |

What EP does, and kontrol will:

1. **Tokens in px, by intent** (`$bg-muted`, `$fg-subtle`, `$control-md`, `$row-compact`) over ramps in `_palette.scss`.
2. **Every Bootstrap variable that can carry a token is assigned before Bootstrap's variables import**, so the stock classes *are* the design: `text-body-secondary` = `$fg-muted`, `text-body-tertiary` = `$fg-subtle`, `bg-body-tertiary` = `$bg-muted`, `small` = 12px, `p-3` = 12px, `card-header` = the 36px panel header, `btn-sm` = 24px.
3. **Density is derived, never set**: `fill-height($height, $line, $borders)` turns a fixed height into Bootstrap's padding variables.
4. **`globals.scss` holds only what no Sass variable reaches** (the white default button, grey badge, card-header and modal-title size).
5. **A module is for layout Bootstrap cannot express** (shell grid, fixed bar height, chip, tab underline); a screen never styles a value.
6. **`check-styles` blocks literals**, so a missing value becomes a token.

kontrol has 1, 3, 6 and half of 2. The gap is the other half of 2 and all of 5.

Decided: add `react-bootstrap-icons`; keep the Sources side nav as a kontrol-own
part; status colours move to Bootstrap's subtle badges; plan covers the whole
track.

## Naming: plan is one area of kontrol

`components/` and `styles/` are flat today, so gosplan's parts read as kontrol's
own. They follow the area layout `lib/` and `app/` already have:
`components/` and `styles/` hold only shared parts; an area's go in
`components/<area>/` and `styles/<area>/`. Done as the first commit of step 2,
before EP's parts arrive under the shared names.

| Today | Becomes | Why |
| --- | --- | --- |
| `FilterBar`, `StatusFilter` | deleted in step 3; until then `plan/SourceFilters`, `plan/SourceStatusFilter` | filter only sources |
| `EventLog` (+ module) | `plan/SourceHistory` | a source's events |
| `MergeButton` | `plan/SourceMerge` | merges sources |
| `AddSignalForm`, `DeleteSignalButton`, `SignalNote` (+ module), `IssueLabel` | `plan/` under the same names | already named for plan's things |
| `SyncButton` | `plan/SyncButton` | runs plan's sync |
| `Sources`, `Source`, `Customers`, `Unlinked`, `Delivered` modules | `styles/plan/` until step 3 deletes them | plan's screens |
| `StatusText` (step 2) | `plan/SourceStatus` | the statuses are a source's; no shared status part until a second area has one |
| `Account` module, `RotateSecret`, `CopyField` | stay shared | accounts are core |

What is shared but speaks plan, fixed in step 2:

- `AppBar` takes `lastSync` and `unlinked` and holds "Find a source" and the
  sync button; `app/layout.tsx` reads both from `lib/plan`. The bar becomes
  area-neutral: its Planning menu is `plan/PlanMenu`, rendering its own unlinked
  count, and sync and source search move to the Sources toolbar.
- `SourceStatus` the type lives in `lib/core/db.ts` with the table types; it is
  re-exported from `lib/plan/schemas.ts`, and parts import it from there.
- The empty `app/sources/` directory is removed.

`check-areas` extends to components: a file directly in `components/` imports no
`lib/<area>` but `core`; `components/<area>/` follows that area's rule.

## Step 1 — Token layer (no screen rewritten)

Files: `kontrol/styles/{_palette,_fonts,_units,variables,globals}.scss`,
`scripts/check-styles.ts`, `AGENTS.md`, `app/layout.tsx`, `components/FontPreload.tsx`.

- Split `variables.scss` as EP has it: ramps to `_palette.scss`, families and a
  `font-faces` mixin to `_fonts.scss`, `px-to-rem` to `_units.scss`. Import order
  stays: palette, fonts, `bootstrap/scss/functions`, units, Tools tokens,
  overrides, Bootstrap variables + mixins, layout tokens, mixins.
- Take EP's re-pointings kontrol lacks: `$body-emphasis-color`,
  `$body-tertiary-bg`, `$body-secondary-bg`, `$small-font-size`,
  `$card-border-color`, `$modal-footer-bg`, `$input-group-addon-bg/-color`,
  `$warning-bg-subtle`, `$danger-bg-subtle`.
- Re-point further, for what kontrol's screens and the mockups use and EP's did
  not need (all confirmed present in Bootstrap 5.3's `_variables.scss`):

  | Mockup / gosplan class | Bootstrap carrier | Variables set |
  | --- | --- | --- |
  | `os-kbd` | `<kbd>` | `$kbd-bg: $bg-inset`, `$kbd-color: $fg-muted`, `$kbd-font-size` (11px), `$kbd-padding-y: 0`, `$kbd-padding-x: $sp-4`; hairline border in globals |
  | selected / hovered row | `table-active`, `table-hover` | `$table-active-bg: $bg-selected`, `$table-hover-bg: $bg-muted` |
  | `os-menu`, `.menu`, `.groupLabel` | `Dropdown`, `DropdownHeader` | colours and shape only: `$dropdown-border-color`, `$dropdown-border-radius: $radius-md`, `$dropdown-link-hover-bg` and `-active-bg: $bg-selected`, `$dropdown-link-active-color: $fg`, `$dropdown-header-color: $fg-muted`. Row height, width and shadow stay in EP's `Menu.module.scss` |
  | `os-notice`, status pills | `Alert`, `Badge bg="…-subtle"` | all four `$*-bg-subtle` (ramp 50), `$*-border-subtle` (ramp 200), `$*-text-emphasis` (the status colour); `$alert-padding-y/-x`, `$alert-margin-bottom: 0` |
  | `os-field-label`, `.optional`, `.hint` | `form-label`, `form-text` | `$form-label-font-size: $font-size-sm`, `$form-label-font-weight: $weight-strong`, `$form-label-margin-bottom: $sp-4`, `$form-text-color: $fg-muted` |
  | dialog paddings | `Modal` | `$modal-inner-padding: $sp-16`, `$modal-header-padding-y` from `$panel-header` |

- `globals.scss`: `@include font-faces`; add EP's `.card-header`, `.modal-title`
  and stacked-backdrop rules; delete `.status-*`, `.row-*`, `.badge-on-*`,
  `.icon` once step 3 removes their last use (they stay through steps 1–2).
- `check-styles.ts`: replace with EP's (`site/scripts/check-styles.mts`): the
  token-file set, negative lengths, multi-line `style` props, hex in `.ts/.tsx`,
  tests skipped.
- `AGENTS.md`: EP's "Styling" and "Admin" rules, reworded for kontrol; the
  operative line is "before writing a class, look for a utility or component,
  then for a Bootstrap variable that closes the gap, set in `variables.scss`".
- `FontPreload` in the root layout's `<head>`.

Not re-pointed: `$nav-link-*`, `$nav-pills-*`, `$nav-underline-*`. Every nav
shares them, so a 28px side-nav row and a 36px tab would fight over one padding;
nav links, tabs, the side nav and filter chips are modules, as in EP.

Leaves: the old screens running, a little changed (card headers, dialogs, menus),
on a foundation where stock Bootstrap classes are correct.

## Step 2 — Shell and parts

Copied from `everypolitician/site/components/admin/` with their modules
(`styles/admin/*.module.scss`) and tests, into `kontrol/components/` and
`kontrol/styles/`; `/admin` prefixes and cadre types removed.

- New dependency: `react-bootstrap-icons`. `components/Icon.tsx` goes in step 3.
- Shell: `AdminShell` (as `AppShell`), `AppBar`, `NavLink`, a Planning menu after
  `RegimesMenu` + `Menu.module.scss`. The unlinked count is a
  `Badge bg="body-secondary" pill`, replacing `.counter`.
- View chrome: `Toolbar` (with `parent` breadcrumb), `Frame`, `DataTable`,
  `Pager`, `SearchInput`, `ListSearch` + `useUrlQuery` (the logic already
  inlined in `FilterBar.tsx`), `EmptyState`, `Notice`, `DetailTabs`.
- `SortHeader`: takes `href` and `direction`, not EP's `Sorting` type; kontrol's
  sort keys stay as `lib/plan/sourcesHref.ts` and the API schema define them.
- Filters: `FilterMenu` (option gains an optional `count`), `FilterPill`,
  `FilterLink`.
- Dialogs and writes: `Dialog` unchanged. `ActionForm` without EP's audit note;
  `lib/core/actions.ts` gets `attempt`, returning `{ok}` or `{ok: false, detail}`
  from kontrol's own error class in `lib/core/errors.ts`. `DeleteButton`.
- Values: `Code`, `Stamp`, `Num`, `Missing`, `Hint`, `ExternalLink`,
  `StatusText` (healthy `live` muted; `pending` warning, `untracked` info,
  `deprecated` danger, `closed` light — replacing `$status-colors`).
  `formatNumber`, `formatDay`, `formatStamp` join `lib/core/format.ts`,
  replacing `formatCount`/`formatTime` where they overlap.
- kontrol-own: `SideNav`, kept with a module of its own, as EP keeps one for
  `NavLink` and `DetailTabs`: its count becomes a `Badge`, its tokens stay.
- Tests: Vitest gets two projects — the existing node + Postgres one for `lib/`,
  and a jsdom one with `@testing-library/jest-dom` for `components/` — so a part's
  test never opens the database.

Leaves: both sets of components side by side; screens still on the old ones.

## Step 3 — Planning and account screens rebuilt

Same content and URLs; composed in the page file from the parts.

| Screen | Becomes | Module left |
| --- | --- | --- |
| `/plan/sources` | `SideNav`, `Toolbar`, `ListSearch` + three `FilterMenu`s + `FilterPill`s, `Frame`/`DataTable`/`SortHeader`/`Pager`, `EmptyState`; `FilterBar.tsx` and `StatusFilter.tsx` deleted | side-nav + content split only |
| `/plan/sources/[id]` | `Toolbar parent`, `Card`s with `DataTable kind="log"`, badges with `d-flex flex-wrap gap-2`, `EventLog` after EP's `HistoryLog`, `MergeButton` on `Dialog` + `ActionForm` | two-column split |
| `/plan/unlinked` | `DataTable` with `table-active` row, `Pager`, candidate `ListGroup flush`, `card-footer` | list/detail split |
| `/plan/customers`, `[id]` | `DataTable`, `Num`, `Stamp`; `AddSignalForm` on `Combobox` + `ActionForm`; row tint via `table-*` variants | main/aside split |
| `/plan/delivered` | `Frame`/`DataTable`/`EmptyState` | none |
| `/account` | `Card`, EP's `Fields`, `CopyField`, `RotateSecret` on `Dialog` | single-column width |

Then delete: `Sources`, `Source`, `Customers`, `Unlinked`, `Delivered`,
`Account`, `EventLog`, `Toolbar`, `AppBar` modules as replaced; `Icon.tsx`; from
`variables.scss` the tokens and mixins with no use left (`$chip-icon-size`,
`$pill-icon-size`, `$counter-size`, `$hairline`, `$font-size-xs`, `$icon-size`,
`$status-colors`, `count-font`, `strip-footer`, `row-list`, `table-head`,
`clip`); the `.status-*`, `.row-*`, `.badge-on-*`, `.icon` globals
(`IssueLabel` uses `text-body` / `text-white`).

`design.md` is updated where this decides otherwise: the side nav stays.

## For track C

The review and positions mockups are transcribed by the same table: each `os-*`
class in the table above has a Bootstrap carrier after step 1; tabs in a panel
head reuse `DetailTabs`' module, and their helmet CSS becomes a
screen's layout module (the toggle cell, the tri-state control, the YAML
editor's line grid). No `os-*` class, inline px value or helmet rule is copied.

## Verification

- After each step: `npm run lint`, `npx tsc --noEmit`, `npm test`,
  `npm run check-styles`, `npm run check-areas`, `npm run build`.
- Step 1: a scratch page (not committed) rendering stock `Table hover`, `Card`
  with header and footer, `Dropdown`, `Alert`, `Badge bg="warning-subtle"`,
  `<kbd>`, `Form.Label`, `Modal`; measured in Chrome against the
  tokens: 28px rows and controls, 24px `btn-sm`, 36px card header, 13/20 body,
  12px `small`.
- Steps 2–3: dev server bound to the Tailscale address on a cloned database; the
  four workflows of `openapi.md` through the UI; screenshots of each screen
  before and after to `/Users/pudo/tmp/kontrol/`.
- Measure at the end: lines under `styles/*.module.scss` and distinct
  `styles.x` uses, against today's ~930 and 159. Expect both to fall by more
  than half while the parts' own modules are added.
