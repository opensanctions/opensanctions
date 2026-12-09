---
name: review-crawler
description: Review a new or changed crawler (its dataset .yml and code), given a dataset .yml path or a PR, against the merge checklist in zavod/docs, and draft inline PR comments on request. Use when asked to review a crawler, a dataset or a crawler PR.
argument-hint: "<PR URL or number | dataset .yml path>"
allowed-tools: Read, Write, Glob, Grep, Bash, WebFetch, WebSearch, Agent
---

# Review a crawler

Review the crawler at: $ARGUMENTS

## 1. Get the code

If given a PR (URL or number), check out its head in a worktree in the scratchpad, so the
user's checkout stays untouched:

```bash
gh pr view <n> --json title,author,body,files
gh pr diff <n>
git fetch origin pull/<n>/head:review-<n>
git worktree add <scratchpad>/review-<n> review-<n>
```

Read the existing review comments and the author's replies before reviewing, and don't
raise a point another reviewer has already made:

```bash
gh api repos/opensanctions/opensanctions/pulls/<n>/comments --paginate \
  --jq '.[] | {user: .user.login, path, line, body}'
gh pr view <n> --comments
```

Review what the PR adds or changes. On a PR that touches an existing crawler, leave the
untouched parts alone.

If given a dataset path, diff its directory against `origin/main`, including uncommitted
changes.

Crawl and export the dataset. From a worktree, point zavod at the worktree's metadata
and keep the output out of the user's `data/`:

```bash
ZAVOD_META_RESOURCE_PATH=<worktree>/meta OPENSANCTIONS_DATA_PATH=<scratchpad>/data \
  zavod crawl <worktree>/datasets/.../<name>.yml
ZAVOD_META_RESOURCE_PATH=<worktree>/meta OPENSANCTIONS_DATA_PATH=<scratchpad>/data \
  zavod export <worktree>/datasets/.../<name>.yml
```

If the crawl can't run locally, for example because the source needs Zyte geolocation or
takes too long, say so. For a dataset already in production, read its latest artifacts
instead (`python -m contrib.maintenance.diagnose <name>`). Otherwise, ask the user to run it.

## 2. Run the merge checklist

See [the merge checklist](../../../zavod/docs/best_practices/merge_checklist.md). Go
through it item by item, including the guides it links, and record whether the crawler
meets each item, misses it, or it doesn't apply, with the evidence.

Before keeping a miss:

- Cite the doc section, or an existing crawler, that the code breaks. A fix proposed
  for it must also come from a doc or an existing crawler.
- Confirm it happens in the crawl output. A risk the data doesn't show is a question, not
  a miss.
- Compare the crawler's length and structure with the reference crawler the checklist
  names.

Anything you can't cite or confirm goes in the questions, or is dropped.

## 3. Report

In chat: the checklist with one row per item. Then the misses, numbered, split into
**blocking** (wrong or missing data, scope, structure) and **nits**. Give each miss its
`file:line`, its evidence and the doc it breaks. Lead with the blocking misses. Then list,
as questions for the reviewer, anything that looks wrong but no doc covers.

If given a dataset path, stop here and offer to fix the misses.

## 4. Draft inline comments

If given a PR, and only when the user asks, draft comments for the misses they pick.
Write the review to `<scratchpad>/review_<n>.json`:

```json
{
  "event": "COMMENT",
  "body": "",
  "comments": [{"path": "datasets/xx/foo/crawler.py", "line": 42, "body": "..."}]
}
```

`line` is the line number in the PR head's version of the file. Write each comment in a
few plain sentences, without emojis, and link the doc it relies on. Start a nit with
`(nit)`. Add a one-click `suggestion` block only when the fix is settled, never on a
question the author still has to decide. Show the drafts in chat and **post only after
the user explicitly approves**. Never reply to existing comments.

```bash
SHA=$(gh pr view <n> --json headRefOid --jq .headRefOid)
jq --arg sha "$SHA" '. + {commit_id: $sha} | .comments |= map(. + {side: "RIGHT"})' \
  <scratchpad>/review_<n>.json \
  | gh api -X POST repos/opensanctions/opensanctions/pulls/<n>/reviews --input - \
      --jq '{state, html_url}'
```

Remove the worktree when done: `git worktree remove <scratchpad>/review-<n>`.
