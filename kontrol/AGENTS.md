<!-- BEGIN:nextjs-agent-rules -->

## This is NOT the Next.js you know

This version has breaking changes — APIs, conventions, and file structure may all differ from your training data. Read the relevant guide in `node_modules/next/dist/docs/` (resolved from this file's directory; in monorepos the `next` package may not be visible from the repo root) before writing any code. Heed deprecation notices.

This block is written and re-added by `next dev` — verify at `node_modules/next/dist/server/lib/generate-agent-files.js`. Removing it from a diff only re-creates the uncommitted change; committing it with your work keeps the tree clean.

<!-- END:nextjs-agent-rules -->

- Use of useEffect and setTimeout is a last resort. Investigate React-native approaches where possible.
- Navigate with `<Link>` or `next/form`, not `router.push` in click handlers.
- Keep list filters, sorting and paging in the URL, not in component state.
- Render in Server Components; use client components only for interactivity, and mutate through server actions.
- Use only tokens from `styles/variables.scss` in styles; run `npm run check-styles`.
- Every operation is a `lib/` function taking schema-parsed input and returning a schema type; route handlers and server actions only adapt it, and every read or write the UI makes is also an API endpoint.
- Code lives in areas under `lib/`, with matching `app/<area>/` pages and `app/api/<area>/` routes. `lib/core` imports no area, `lib/datasets` only `core`, and every other area only `core` and `datasets`, never another area; run `npm run check-areas`. A dataset's name is the only thing areas share.
- Each area keeps its own `schemas.ts` and `openapi.ts`; `lib/operations.ts` composes them.

<!-- BEGIN:nextjs-agent-upgrade -->

## Next.js upgrade reminders

Upgrade reminders emitted by this project's installed Next.js CLI during `next dev` or `next build` are part of the `experimental.agentUpgrade` workflow. Follow these reminders' instructions while respecting user instructions declining upgrades.

<!-- END:nextjs-agent-upgrade -->
