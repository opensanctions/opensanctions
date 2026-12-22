<!-- BEGIN:nextjs-agent-rules -->

## This is NOT the Next.js you know

This version has breaking changes — APIs, conventions, and file structure may all differ from your training data. Read the relevant guide in `node_modules/next/dist/docs/` (resolved from this file's directory; in monorepos the `next` package may not be visible from the repo root) before writing any code. Heed deprecation notices.

This block is written and re-added by `next dev` — verify at `node_modules/next/dist/server/lib/generate-agent-files.js`. Removing it from a diff only re-creates the uncommitted change; committing it with your work keeps the tree clean.

<!-- END:nextjs-agent-rules -->

- Use of useEffect and setTimeout is a last resort. Investigate React-native approaches where possible.
- Navigate with `<Link>` or `next/form`, not `router.push` in click handlers.
- Keep list filters, sorting and paging in the URL, not in component state.
- Render in Server Components; use client components only for interactivity, and mutate through server actions.
- Every entry point names the permission it needs (`lib/core/authz.ts`): a route in `endpoint`, a server action in `act` or `ask`, a page through `pageAccess`, and the operation's entry in its area's `openapi.ts`. A control that writes takes the page's `locked` hint and shows itself disabled through `Locked`.
- Styling; the reasoning behind each rule is in the comments of `styles/variables.scss`:
  - Bootstrap is the design system, compiled from kontrol's tokens, so its utilities and react-bootstrap components already carry the design. Before writing a class, look for a utility or component, then for a Bootstrap variable (`node_modules/bootstrap/scss/_variables.scss`) that closes the gap, set in `styles/variables.scss` before Bootstrap's variables import. A class is for what Bootstrap cannot express.
  - The tokens behind Bootstrap's classes: `text-body-secondary` is `$fg-muted`, `text-body-tertiary` is `$fg-subtle`, `bg-body-tertiary` is `$bg-muted`, `bg-body-secondary` is `$bg-inset`, `small` is `$font-size-sm`, `font-monospace` is the code font, `table-active` is the selected row, `bg-*-subtle` with `text-*` is a status pill, a plain `badge` class is the quiet grey pill (react-bootstrap's `Badge` without `bg` is the primary fill), and `<kbd>` is a key. Cards, badges, dialogs, menus, alerts, form labels and input groups are themed in `variables.scss` and `globals.scss`.
  - Every colour, length and font weight is a named token: colours only from the ramps in `styles/_palette.scss`, the rest named in `variables.scss` by what it is for (`$fg-muted`, `$border`), never a ramp step or a literal. Lengths are named in px and converted with `px-to-rem`.
  - A CSS module is for what Bootstrap has no notion of: the fixed-height density, a component's own layout such as a grid, nav links, tabs and chips. It uses only the tokens and mixins of `variables.scss`, and no screen styles a value itself.
  - An action inside a table row is an icon button (`btn btn-sm btn-outline-secondary border-0`) beside the plain value it changes, never the value drawn as a button. A row's menu is an icon-only `DropdownToggle bsPrefix="btn"`, which leaves out the caret, in a cell with `actionsCell` from `components/DataTable.tsx`. Buttons in a `Toolbar` are default size.
  - A list's search box, filter menus and pills sit in a `FilterBar` under the `Toolbar`. A toggle is a `btn btn-sm` that takes `btn-primary` when set; a module gives it only its width and its unset colours, through Bootstrap's `--bs-btn-*` properties.
  - `components/` and `styles/` hold shared parts; an area's go in `components/<area>/` and `styles/<area>/`. `components/accounts/` is the accounts screen's own parts and imports only `lib/core`.
  - Density comes from fixed heights (28px controls and rows, 40px bars, 36px panel headers); padding is derived from them with `fill-height`, never set by hand.
  - Spacing follows the 4px grid, which is Bootstrap's spacer scale: 4px inside controls (`1`), 8px between controls (`2`), 12px panel padding (`3`), 16px page gutter (`4`), 24px between sections (`5`), 32px only in empty states (`6`).
  - Status is a word first; colour marks only the exception, never a healthy state. Nothing casts a shadow at rest, and nothing is larger than the view's one title.
  - No literal values in `style` props; run `npm run check-styles`. A line ending in `// literal: <reason>` is an accepted exception, and the reason is required.
- Every operation is a `lib/` function taking schema-parsed input and returning a schema type; route handlers and server actions only adapt it, and every read or write the UI makes is also an API endpoint.
- Code lives in areas under `lib/`, with matching `app/<area>/` pages and `app/api/<area>/` routes. `lib/core` imports no area, `lib/datasets` only `core`, and every other area only `core` and `datasets`, never another area; run `npm run check-areas`. A dataset's name is the only thing areas share.
- Each area keeps its own `schemas.ts` and `openapi.ts`; `lib/operations.ts` composes them.

<!-- BEGIN:nextjs-agent-upgrade -->

## Next.js upgrade reminders

Upgrade reminders emitted by this project's installed Next.js CLI during `next dev` or `next build` are part of the `experimental.agentUpgrade` workflow. Follow these reminders' instructions while respecting user instructions declining upgrades.

<!-- END:nextjs-agent-upgrade -->
