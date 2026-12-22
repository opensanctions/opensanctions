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

## As built

All three steps are done. Where the result differs from what was planned:

- No `ActionForm` or `attempt`: kontrol's actions already return `{error}`
  through `act`, so only `Dialog` was ported.
- `AddSignalForm` keeps its own combobox, restyled; `DetailTabs`, `Combobox`,
  `DeleteButton`, `Refused`, `ExternalLink` and `FilterLink` were not ported,
  having no screen that uses them.
- The customer page's row tint is gone; the status pill carries it.
- The quiet grey pill is the plain `badge` class, since react-bootstrap's
  `Badge` without `bg` is the primary fill.
- The app bar is area-neutral: sync and source search moved to the Sources
  screen, and the unlinked count to the Planning menu's Linking queue entry.
- Module CSS went from about 930 lines to about 500 for the same screens.

The rules that outlive this plan are in `kontrol/AGENTS.md`.

## For track C

The review and positions mockups are transcribed by the same table: each `os-*`
class in the table above has a Bootstrap carrier after step 1; tabs in a panel
head reuse `DetailTabs`' module, and their helmet CSS becomes a
screen's layout module (the toggle cell, the tri-state control, the YAML
editor's line grid). No `os-*` class, inline px value or helmet rule is copied.
