---
description: What is left to build and decide for kontrol — deployment beside gosplan and zavod UI, the switch, their removal, the features not built yet, open questions and what has not been verified
date: 2026-12-23
tags: [kontrol, roadmap, sequencing, gosplan, zavod-ui, deployment, open-questions]
---

# Roadmap

kontrol runs complete on a developer's machine: planning, accounts and
permissions, positions and reviews. How it is built is in `kontrol/DESIGN.md`.
This file holds only what is still ahead. zavod UI and gosplan keep running,
unchanged, until kontrol has replaced both.

## 1. Deploy beside the old tools

- Terraform, registry and the deploying workflow, as `deploy.md` describes, at
  kontrol.opensanctions.org (test: kontrol.test.opensanctions.org).
- Prod's database is a first clone of gosplan's. kontrol's sync runs on it;
  gosplan's keeps running on its own. Test starts empty, is filled by the sync,
  and never gets a copy of prod's plan data.
- An admin grants roles to a first few people on `/accounts`. They use kontrol
  for real reviews and positions (the same data as zavod UI) and look at
  planning read-only: plan data in kontrol is replaced at the switch.

Leaves: kontrol in prod, proven on real work, with nothing depending on it.

## 2. Switch

One short step, at a quiet hour:

1. stop gosplan;
2. clone its database again with `--replace`, by the clone job (`deploy.md`);
   accounts kontrol already had keep their roles, secrets and disabled flags;
3. check: sign in, save a review, edit a position, record a signal, call
   `/api/me` with a secret, run the sync;
4. redirect plan.opensanctions.org and review.opensanctions.org to kontrol;
5. re-point the agents at the new host and paths.

Going back is restarting gosplan and removing the redirects; its database was
only read.

## 3. Remove

Two weeks after the switch, if nobody went back to the old tools: `ui/` and its
workflows, gosplan's code, both services and their Terraform. gosplan's database
is dumped to the backup bucket and dropped with them. Mentions of the review UI
in `zavod/docs` and the root `AGENTS.md` are pointed at kontrol. The full list,
and what is kept, is in `deploy.md`.

## Still to build

Not ordered among themselves; none blocks the stages above.

- **Start review**, from the reviews index and a dataset's list: the next
  review to do without a review to come from. `nextReview` requires `after`
  today.
- **Translation** of a source document's text in the review editor, which zavod
  UI has. It spends an OpenAI key and belongs to reading a review, so it needs
  `review:read`.
- **The dataset page** that composes the areas under one dataset name.
- **Audit of account changes**: who granted what.
- **Alerting and probes**, listed under Open in `deploy.md`.

## Open

| Question | Blocks |
| --- | --- |
| Whether translation is a review operation or a core utility | translation |
| Whether the sync also mirrors unpublished datasets from the repository's `.yml` files, so a dataset in development is more than "has reviews" | the dataset page |
| Whether positions belong on a dataset page: a position's `dataset` is only where it was first seen | the dataset page |
| Test and prod have separate account sets; whether that is wanted or a nuisance | nothing |
| Whether the final dump of gosplan's database is kept indefinitely or expires | stage 3 |

Deployment's own open questions are in `deploy.md`.

## Not verified yet

- Positions, reviews and `/accounts` clicked through in a browser: keys,
  optimistic saving, the editor, dialogs, full-height layout.
- A crawler run reading rows kontrol wrote. zavod's table model was read back
  for a position; no crawl was run against kontrol's writes.
- zavod UI and kontrol open on one review: a save in either shows in the other
  after a reload, and the history holds both versions.
- The planning workflows of `kontrol/openapi.md` giving the same result as in
  gosplan on a fresh clone, after the screens were rebuilt.
