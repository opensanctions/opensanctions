---
description: The reviews area of kontrol as an API — the five operations under /api/reviews, what a list row and a read return, how a save is validated and versioned, and what is left for the screens
date: 2026-12-22
tags: [kontrol, reviews, api, operations, zavod, json-schema]
---

# Reviews API

## Context

kontrol replaces zavod UI (`ui/`) for reviewing extraction results. Track C of
`plans/kontrol/roadmap.md` calls for review operations and API routes before the
screens. Positions are already ported and are the pattern to follow; reviews have
only a resource in `authz` and an unused `review-editor` role. This change adds the
reviews area as operations and `/api/reviews` routes, so the screens of the mockup
("zavod review UI" canvas: Reviews, Dataset, Entry) can be built on them next.

API only: no pages, no navigation entry, no editor, no translation.

## Decisions (from the question rounds)

- **Paths, fully explicit** (replaces the sketch in `architecture.md`):

  | Operation | Entry | Endpoint | Permission |
  | --- | --- | --- | --- |
  | per-dataset counts | `listReviewDatasets` | `GET /api/reviews/datasets` | `review:read` |
  | list a dataset's reviews | `listReviews` | `GET /api/reviews/datasets/{dataset}/reviews` | `review:read` |
  | read a review | `getReview` | `GET /api/reviews/datasets/{dataset}/reviews/{key}` | `review:read` |
  | save or accept | `updateReview` | `PATCH /api/reviews/datasets/{dataset}/reviews/{key}` | `review:write` |
  | next review to do | `nextReview` | `GET /api/reviews/datasets/{dataset}/next?after={key}` | `review:read` |

- **Counts**: per dataset `{ dataset, total, todo, accepted }`, over live rows of the
  dataset's latest `last_seen_version`; every dataset with reviews, most to do first.
- **List**: `q`, `status` (`todo` | `accepted`), `sort` (`modified` | `-modified`),
  `limit` (default 50, max 1000), `offset`; answers `{ total, limit, offset, reviews }`.
  - Default order: to review first, oldest change first, key as tie-break.
  - `q`: every word must appear (ILIKE) in source text, source URL, reviewer,
    original extraction or extracted data — as `ui/lib/db.ts` today.
  - A row: `key`, `accepted`, `modified_at`, `modified_by`, `source_url`,
    `source_label`, `extracted_data`. Never `source_value`. The Extraction column
    is rendered client-side from `extracted_data`.
  - A dataset without reviews is an empty page, not 404.
- **Read**: every column a screen needs (`source_value`, `source_mime_type`,
  `source_label`, `source_url`, `extraction_schema`, `original_extraction`,
  `extracted_data`, `origin`, `accepted`, `modified_at`, `modified_by`,
  `last_seen_version`), `current` (seen in the latest run or not) and
  `related_entities` (entity ids from `review_entity` for that version). Unknown
  key: 404.
- **Write**: `PATCH` body `{ extracted_data?, accepted? }`, only what is named changes.
  - Last write wins; no version check. Serialised per review as positions are
    (advisory lock, supersede live rows, insert the copy by `INSERT … SELECT` so
    zavod's naive-UTC times never pass through JS), `modified_by` = account name.
  - A change that changes nothing writes no version.
  - `extracted_data`, when sent, must match the review's `extraction_schema`, else
    400 with the validator's messages. Accepting without data is not re-validated.
  - A field the schema does not name is refused too, at any depth, unless the
    schema says what else an object allows: pydantic's schemas leave objects
    open, and its models drop an unknown field silently.
  - Un-accepting is allowed. Reviews not seen in the latest run stay writable.
  - Roles decide: a job with `review-editor` may accept.
- **Next**: `after` required; answers `{ key }`, the next unaccepted review of the
  latest run in the caller's own order (`md5(account name || key)`), wrapping
  round; `{ key: null }` when nothing is left.
- **Validator**: `json-schema-library` (new dependency, approved), as `ui/` uses
  it. One pure function, so the editor screen can later import the same one.
- **Left out**: Start review (next without a cursor), history, translation.

## Screens

Three pages on the operations above, called in-process; writes are the server
actions in `app/reviews/actions.ts`.

- `/reviews`: datasets with their counts; a filter box narrows the loaded rows.
- `/reviews/[dataset]`: the paged list. The URL holds `q`, `status`, `sort`,
  `limit` and `offset`, parsed with `ReviewListQuery`. The extraction column is
  `extractionBits` (`lib/reviews/display.ts`): the fields that say something, in
  the extraction's own order.
- `/reviews/[dataset]/[key]`: `ReviewEntry` holds the draft YAML, the accepted
  box and what is being looked for; the page keys it by `modified_at`, so a save
  starts it again from what was saved. `readDraft` (`lib/reviews/draft.ts`) runs
  the server's validator in the browser and its first problem disables saving.
  - Accept and next saves with `accepted: true` and redirects to the caller's
    next review, or to `/reviews` when none is left. Skip is a link to that same
    next review.
  - Cmd/Ctrl+S and Cmd/Ctrl+Enter are heard by the entry's root element, which
    keeps the focus inside it; the editor has the focus on open.
  - `text/html` sources render through `Element.setHTML`; text found in them is
    marked with the CSS Custom Highlight API, whose rule is in `globals.scss`
    because a module would rename the highlight.
  - `CodeView` is the only place CodeMirror is set up.
  - Related entities are iframes of the website's entity preview.

## Tests

- `test/zavod.sql`: add `review` and `review_entity` as `pg_dump -s` gives them
  (local database `opensanctions` has both); `test/setup.ts` truncates them;
  `test/fixtures.ts` gains `makeReview` (and a related-entity option).
- `lib/reviews/read.test.ts`, `write.test.ts`, `validate.test.ts`: one test per
  rule, variations as parametrized rows. Rules: counts cover the latest run only;
  search needs every word; status filters; each sort order; paging is stable; a
  row never carries the source text; read marks a review not in the latest run and
  lists its related entities; a save supersedes and keeps the old version; only
  named fields change; a no-op writes nothing; invalid data is refused and nothing
  is written; simultaneous saves leave one live row; next follows the caller's
  order, wraps, skips accepted and older runs, and is null when none is left. The
  three `ui/` test files' assertions are covered by these.
- `app/api/permissions.test.ts` covers the new routes through the OpenAPI document.

## Verification

- In `kontrol/`: `npm test`, `npm run lint`, `npm run check-openapi`,
  `check-access`, `check-areas`, `npm run build`.
- Validator against real data: a throwaway script reads the 7,071 reviews of the
  local `opensanctions` database and confirms each `extracted_data` passes
  `validateExtraction` with its own `extraction_schema`. Any failure is reported,
  not worked around.
- End to end, on a copy (`createdb -T opensanctions kontrol_reviews_try`) so local
  data is untouched: run the dev server on the Tailscale address with
  `ZAVOD_DATABASE_URI` pointing at the copy, make a job secret with
  `npm run account`, then `curl` counts, list (with `q`, `status`, `sort`), read,
  `PATCH`, next. Confirm in SQL that the old row has `deleted_at` and the new one
  the job's name, and that zavod reads it: `Review.by_key` from
  `zavod.stateful.review` returns the saved `extracted_data`. Drop the copy and
  stop the server afterwards.
- Nothing is pushed until the results have been shown.
