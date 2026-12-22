---
description: Domain model of kontrol, the pipeline management app — its four areas (plan, datasets, reviews, positions), the dataset as the hub that links them, the rules that keep them separate, and the vocabulary
date: 2026-12-22
tags: [kontrol, domain-model, plan, datasets, reviews, positions, vocabulary]
---

# Domain

kontrol is one management interface for the OpenSanctions data pipeline, from a
source someone asks for to a dataset being retired. It merges two tools:

- **gosplan** (`operations/gosplan`, plan.opensanctions.org): which sources exist
  or are wanted, which customers asked, where each stands.
- **zavod UI** (`opensanctions/ui`, review.opensanctions.org): human review of
  extraction results and categorisation of PEP positions.

It keeps these as separate areas of one model, and leaves clean room for more
(dataset diagnostics, issue and error statistics and the like, none of which is
planned here).

## Four areas

| Area | Question it answers | Things | Truth lives in | Written by |
| --- | --- | --- | --- | --- |
| **Plan** | What might we publish, and who wants it? | source, planning issue, signal, customer, alias, territory, source history | kontrol's database | people, and the sync |
| **Datasets** | What exists? | dataset | the dataset's `.yml`, published in the catalogs; mirrored here | the sync only |
| **Reviews** | Which extraction results need a human? | review | zavod's database | crawlers, then reviewers |
| **Positions** | Which positions make a PEP? | position | zavod's database | crawlers, then reviewers |

Accounts are not a domain area; they are in `accounts.md`.

## The dataset is the hub

A **dataset** is a real unit of the pipeline, identified by its name
(`us_ofac_sdn`). Every other area points at it by that name and at nothing else:

- a **source** (plan) has zero or more datasets: zero while it is only an idea,
  several when one publication is crawled in parts;
- a **review** belongs to one dataset;
- a **position** was first seen in one dataset.

So a dataset page can later be composed, without any area knowing another, by
asking each one for what it holds under that name: the source and its customers
and issues from plan, counts from reviews and positions, runtime facts from
whatever comes next.

Three rules keep that possible:

1. **Areas depend on datasets, never on each other.** Plan does not know reviews
   exist, nor the reverse. Only a page composes across areas.
2. **A dataset name is the only key that crosses a boundary**, including the one
   between the two databases. No foreign key crosses.
3. **A dataset may be known before it is catalogued.** Reviews exist for crawlers
   that are not published, and on test. The datasets area must answer for a name
   the catalog does not hold, with what is known and the rest marked missing.

## Lifecycle, read off the model

Nothing is stored for this; it is the join of plan and datasets:

1. asked for or spotted: a source with signals, no issue (`untracked`);
2. planned: a source with an open issue (`pending`), or decided against
   (`closed`);
3. in development: a dataset name with reviews but no catalog entry;
4. published: a catalogued dataset (`live`);
5. retired: all of a source's datasets deprecated (`deprecated`).

The derived source status, taken over from gosplan, gives 1, 2, 4 and 5.

## Words

- **Source** means only the planning thing: a publication we track. It is not a
  crawler's input.
- **Dataset** means only the pipeline thing with a name and a `.yml`. Never
  "source dataset", never a collection.
- A review's `source_value`, `source_url` and `source_label` keep their column
  names, which are zavod's, but the UI calls that pane the **source document**,
  so "source" has one meaning on screen.
- **Customer** is a company with at least one signal; **signal** is one request.
- **Planning issue** is a GitHub issue in `crawler-planning`; the pipeline's
  runtime issues, when they arrive, need another word.
- **Stub** is a source the sync made for a catalogued dataset that nobody has
  merged or confirmed yet; **tombstone** is a source merged into another.

## Not here

- The dataset page that shows everything about one dataset. Only the separation
  that allows it.
- Dataset diagnostics, runtime statistics, issue and error statistics.
- Any change to what zavod writes or to its tables.

## Open

- Whether the sync should also mirror datasets from somewhere that knows
  unpublished ones (the repository's `.yml` files), so stage 3 of the lifecycle
  is more than "has reviews".
- A position's `dataset` is where it was first seen, and most come from one
  dataset; whether positions belong on a dataset page at all.

## Verification

The model holds if a new area can be described by one row of the table and one
sentence saying how it points at a dataset, without changing any other row.
