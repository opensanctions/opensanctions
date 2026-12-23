kontrol is OpenSanctions' management interface for its data pipeline. Developers, the data manager, the product manager and customer success use it, often through an agent session working alongside them. It has five areas, which share nothing but a dataset's name:

- **Planning**, under `/api/plan/`: which data sources OpenSanctions publishes or might publish, which customers asked for them, and where each one stands.
- **Datasets**, under `/api/datasets/`: what the catalogs say about each published dataset.
- **Positions**, under `/api/positions`: the public offices crawlers have found, and whether holding one makes a person politically exposed.
- **Reviews**, under `/api/reviews/`: extraction results that a crawler wants a person to check before it uses them.
- **Resolver**, under `/api/resolver/`: which records are one entity, the decisions that say so, and what each record states. Read-only.

Every request needs an account's API secret as a bearer token, and every write is attributed to that account. `GET /api/me` says which account a secret belongs to and what it may do, and `POST /api/me/rotate` replaces a user's own secret. Under `/api/accounts` an account with the role `admin` creates jobs, changes roles, disables accounts, replaces a job's secret and revokes a user's. Reading planning needs the role `plan-viewer`, reading reviews, positions and the resolver the role `data-viewer`, changing planning the role `plan-editor`, changing positions the role `position-editor`, changing reviews the role `review-editor`; each operation says what it requires, and answers 403 to an account without it. A user's secret is suspended while they haven't signed in to the web UI for over two weeks; signing in again revives it. Wherever a response names who did something, it is the account's name; `sync` is the sync. Bodies are JSON, and every non-2xx response is `{"error": "..."}`. Source, signal and event ids are integers; companies are identified by their HubSpot company id, a string of digits.

## Planning model

- **Source**: a data source OpenSanctions tracks, published or not. Everything else links to a source. A source has a name, a status and a stub flag.
- **Dataset**: an entry in the OpenSanctions or KYB catalog, identified by its name (e.g. `us_ofac_sdn`). Linked to one source. `GET /api/datasets/{name}` gives the catalog's facts about it; everything under `/api/plan/` is planning.
- **Issue**: a planning issue in the GitHub repository `opensanctions/crawler-planning`, identified by its number. Linked to one source.
- **Signal**: a customer's request for a source: the HubSpot company id, an optional note, an optional URL of where they asked (a HubSpot ticket, an email thread, a meeting note), and `requested_on`, the date they asked. Take `requested_on` from the request itself; `created_at` is only when the signal was entered here.
- **Territory**: a jurisdiction that publishes a source, by territory code. The sync links the publisher countries of a source's datasets; other sources need their territories added by hand, or territory filters miss them.
- **Alias**: a name for a source used outside OpenSanctions data, such as on a customer's or vendor's list, so that the next lookup with that wording finds the source. Hostnames of the source's own publisher or data make good aliases. The customer's own hostnames, country names, generic words and descriptive prose never do: they make unrelated sources match.
- **Search text**: what lookups, free-text listing and similar sources match against. It is rebuilt automatically from the source name, its datasets' names, titles, publisher names and acronyms, its issue titles, hostnames from dataset and publisher URLs and issue text, and its aliases. Change it by renaming the source or adding an alias.

### Stubs

The sync creates a source for every catalog dataset that has none. Such a source is a **stub** until someone checks that it doesn't duplicate an existing source, typically one created from a planning issue before the dataset was published. Merging another source into it, moving a dataset or issue onto it, or confirming it clears the flag; signals never change it.

### Tombstones

Merging moves every link of the merged sources onto the surviving source and leaves them behind as **tombstones** pointing at it. Tombstones never appear in lists, lookups or similar sources. Any source id, in a path or a body, may be a tombstone's id and then acts on its survivor; only the merge endpoint rejects tombstones.

### Status

Each source has one status, derived from its links whenever they change; the first rule that matches wins:

1. **live**: at least one linked dataset is not deprecated.
2. **deprecated**: all linked datasets are deprecated.
3. **pending**: no dataset, and at least one open issue.
4. **closed**: no dataset, and all issues are closed. A closed issue is a decision, not a launch; its labels say why (out of scope, blocked, duplicate, ...).
5. **untracked**: no dataset and no issue.

Triage lives in GitHub: the labels and open/closed state of the linked issues are authoritative, and kontrol only mirrors them.

## Planning workflows

### Request intake

A customer sends a list of sources they want, often a spreadsheet. Work through it with the human:

1. Find the company with `GET /api/plan/companies/lookup`, and see what it already asked for with `GET /api/plan/customers/{id}`.
2. Resolve each item with `GET /api/plan/datasets/{name}/source` or `GET /api/plan/issues/{number}` if it names a dataset or planning issue, otherwise with `GET /api/plan/sources/lookup`. Check promising hits for duplicates with `GET /api/plan/sources/{id}/similar`.
3. Pick the source with the human. One item can span several sources, and one source can cover several items. Create a source with `POST /api/plan/sources` only when nothing fits, then add its territories.
4. Record each request with `POST /api/plan/signals`.
5. Where the customer's wording differs from the source's names, add it with `POST /api/plan/sources/{id}/aliases`.

Before working through a ticket or email, check `GET /api/plan/signals?url=...`: any result means it was worked through before.

### Catalog linking

After a sync, work through `GET /api/plan/sources?stub=true`. Check each stub's `GET /api/plan/sources/{id}/similar`. If one is the same publication, merge them with `POST /api/plan/sources/{id}/merge`, letting the source with the better name survive, usually the existing one. Otherwise confirm the stub with `POST /api/plan/sources/{id}/confirm`.

### Splitting and correcting

To split a source that covers several publications, create a new one with `POST /api/plan/sources` and move what belongs to it: datasets with `PUT /api/plan/datasets/{name}/source`, issues with `PUT /api/plan/issues/{number}/source`, signals with `PATCH /api/plan/signals/{id}`. The same endpoints fix any wrong link. Delete a signal recorded by mistake with `DELETE /api/plan/signals/{id}`, rename an unclear source with `PATCH /api/plan/sources/{id}`, and remove a wrong alias or territory with its `DELETE` endpoint.

### Prioritisation

`GET /api/plan/sources?status=untracked` lists the sources without a planning issue, most requested first; once an issue is filed in GitHub, move it onto the source with `PUT /api/plan/issues/{number}/source`. `status=pending` lists the sources with open issues.

## Planning rules

- The human makes every matching decision: which source a request means, merges, confirms and splits. Propose candidates; do not decide alone.
- Record signals only for real customer requests, not replies to mailings, removal requests, vendor pitches or internal ideas.
- Never put customer names into GitHub, including issues and comments an agent writes; refer to demand in general terms.
- Prefer existing sources: a duplicate source splits the demand.
- The API never writes to GitHub or HubSpot. Planning issues are created and changed in GitHub; the next sync picks them up.

## Positions

A **position** is a public office or role that a crawler found, identified by its entity id (a Wikidata QID where it comes from Wikidata). Its categorisation says whether holders are politically exposed (`is_pep`; null while undecided) and carries topics: one scope at most and any number of roles. Crawlers read the categorisation on their next run, so a change takes effect in the data then. Change it by sending `is_pep`, `topics` or both; `topics` is the whole list the position should have, and of two changes to it the later one holds.

To work through the positions still to categorise, list them with `topic=none` (no topic yet) or `is_pep=null` (undecided) at `offset=0` in the default order, change each, and list again until `total` is 0: a changed position leaves the list, so a growing offset would skip some.

## Reviews

A **review** is one source document (a notice, a table cell, a web page) with what a crawler extracted from it, identified by its dataset and a key. The crawler uses the extraction only once the review is accepted, and reads it on its next run. `original_extraction` is what the crawler extracted; `extracted_data` is the same with any corrections, and must match the review's `extraction_schema`. Lists and counts cover the reviews a dataset's latest run asked for.

To work through a dataset:

1. `GET /api/reviews/datasets` shows which datasets have reviews to do.
2. `GET /api/reviews/datasets/{dataset}/reviews?status=todo` lists them without their source documents; `q` searches the documents and the extractions.
3. `GET /api/reviews/datasets/{dataset}/reviews/{key}` gives one review whole. Compare `extracted_data` with `source_value`, following the field descriptions in `extraction_schema`.
4. `PATCH` the same path with `{"accepted": true}` if the extraction is right, or with the corrected `extracted_data` as well. A correction replaces the whole extraction, and is refused if it does not match the schema or has a field the schema does not name.
5. `GET /api/reviews/datasets/{dataset}/next` gives the key of the first review to do, and with `after={key}` the one after that review, in an order of the account's own; its key is null when none is left. Starting there in place of the list keeps two accounts off the same review.

The last save wins, so read a review just before changing it. A crawler run resets a review whose source document and extraction have both changed, and the review is then to do again.

## Resolver

OpenSanctions merges records about the same person, company or vessel from many datasets into one entity. The resolver holds the **decisions** behind that: each is a judgement on a pair of IDs, `positive` (the same), `negative` (different) or `unsure`. The IDs joined by live positive decisions are one **entity**, and the largest of them is its **canonical ID**: a Wikidata QID before a generated `NK-` ID before the ID of a source record. A **statement** is one value of one property of one source record. Everything here is read-only.

A pair has no direction: `target` is only the larger of the two IDs. A decision is never edited; changing one sets `deleted_at` on the row and adds a new row made at the same moment, and removing one only sets `deleted_at`. Times in decisions are ISO 8601 strings in UTC.

To look at one entity, get `/api/resolver/entities/{id}` with any ID. `canonical_id` is the ID that stands for it, `members` every ID in it, and `decisions` every positive, negative and unsure row that touches a member, live and deleted. The live positive ones are what holds the entity together. A live negative or unsure one names in `other_id` the ID kept apart and in `other_canonical_id` the entity that ID is in. A member whose `loaded_as` holds another ID than `canonical_id` has statements that were loaded before the resolver last changed. An ID that is joined to nothing is an entity of one; an ID nothing mentions is a 404.

To read what its records say, get `/api/resolver/entities/{id}/statements`, optionally with `dataset` or `prop`. The statements of all members come at once.

To analyse decisions across entities, page through `/api/resolver/decisions` with `limit` up to 10000 and a growing `offset`, until a page comes back shorter than its limit; there is no total. Filter by `id` (either side of the pair), `target`, `source`, `judgement`, `user` and `state` (`live`, `deleted`, `all`). Rows with the judgement `no_judgement` are a matcher's suggestions with a `score`, not decisions; they come only with `judgement=no_judgement`.
