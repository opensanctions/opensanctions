---
description: Order of building kontrol, the new pipeline management app that merges zavod UI and gosplan — scaffold, parallel tracks, deployment beside the old tools, the switch and their removal
date: 2026-12-22
tags: [kontrol, roadmap, sequencing, gosplan, zavod-ui, deployment]
---

# Roadmap

The what and why are in `domain.md`, `architecture.md`, `accounts.md`,
`database.md`, `design.md` and `port.md`. This file says only in what order.

## Shape

kontrol is a new app in `kontrol/`. zavod UI and gosplan keep running, unchanged,
until kontrol has replaced both. Nothing is taken down to build it, and it can be
deployed, on test and on prod, long before anyone is asked to use it.

## 1. Scaffold

Planned in `scaffold.md`.

- Publication read of gosplan's code.
- `kontrol/` starts as gosplan's code, restructured into the area layout:
  `lib/core/`, `lib/plan/`, `lib/datasets/`, routes under `/api/plan/` and
  `/api/datasets/`.
- Vitest, with tests of gosplan's rules written as each piece is moved.
- The clone script, and the first new migrations: `account` from `users`, the
  `plan_` and dataset-link reshaping. Proven from a clone and from empty.
- CI: lint, tests, `check-styles`, `check-openapi`, `check-access`,
  `check-areas`, build, image.

Leaves: gosplan's function, running locally as kontrol on a cloned database, in
the layout everything else is added to.

## 2. Tracks, in parallel

**A. Design** — tokens, shell, shared parts; then planning's screens rebuilt on
them under the Planning menu.

**B. Accounts** — `authz`, IAP sign-in, bearer authentication, a permission on
every operation's entry, checked by each adapter, account screens, operator script.

**C. Reviews and positions** — the second database connection; operations and
API routes; then their screens, with the adopted mockup features.

A's parts come before any screen work in B and C. C's operations can start
before B lands and take the permission checks when it does.

Leaves: kontrol complete on a developer's machine.

## 3. Deploy beside the old tools

- Terraform, registry and the deploying workflow, as `deploy.md` describes, at
  kontrol.opensanctions.org (test: kontrol.test.opensanctions.org).
- Prod's database is a first clone of gosplan's. kontrol's sync runs on it;
  gosplan's keeps running on its own.
- An admin grants roles to a first few people on `/accounts`. They use kontrol for real reviews and
  positions (the same data as zavod UI) and look at planning read-only, since
  planning writes made here would be lost at the switch.

Leaves: kontrol in prod, proven on real work, with nothing depending on it.

## 4. Switch

One short step, at a quiet hour:

1. stop gosplan;
2. clone its database again and migrate, by the clone job (`deploy.md`); the
   clone script carries kontrol's own accounts and their roles over
   (`database.md`);
3. check: sign in, save a review, edit a position, record a signal, call
   `/api/me` with a secret, run the sync;
4. redirect plan.opensanctions.org and review.opensanctions.org to kontrol;
5. re-point the agents at the new host and paths.

Going back is restarting gosplan and removing the redirects; its database was
only read.

## 5. Remove

Two weeks after the switch, if nobody went back to the old tools: `ui/` and its
workflows, gosplan's code, both services and their Terraform. gosplan's database
is dumped to the backup bucket and dropped with them. The full list, and what is
kept, is in `deploy.md`.

## Afterwards

Not ordered among themselves.

- The dataset page that composes the areas (`domain.md`).
- Review operations not in zavod UI today: start review and the count left to
  review. The status filter is built, and the extraction column is rendered in
  the browser from the list's `extracted_data` (`reviews.md`).
- Audit of account changes.

## Why this order

- **gosplan's code first**: it already has the architecture, so the layout is
  proven by working code before anything new is written into it.
- **Reshaping in the scaffold**: the table and path names are what everything
  else is written against.
- **Deploy before the switch**: reviews and positions can be used in kontrol
  with no cutover at all, which tests the deployment, accounts and roles on real
  work while both old tools remain the fallback.
- **Planning switches in one step** because its data lives in the database being
  cloned; everything else has no state of its own to move.

## Decisions that block

| Decision | Blocks |
| --- | --- |
| Whether the sync reads unpublished datasets from `.yml` | nothing before the switch |
