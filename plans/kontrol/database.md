---
description: Databases of kontrol — its own database, started as a clone of gosplan's and continued by one Kysely migration chain, and the second connection to zavod's database for reviews and positions
date: 2026-12-22
tags: [kontrol, database, migrations, kysely, gosplan, zavod, terraform]
---

# Databases

kontrol uses two databases and owns one of them.

| | kontrol's database | zavod's database |
| --- | --- | --- |
| Holds | accounts, plan, the dataset mirror | `review`, `review_entity`, `position` |
| Schema owned by | kontrol's migrations | zavod's Alembic chain (`zavod/docs/database.md`) |
| kontrol | reads and writes | reads and writes rows, never the schema |
| Setting | `KONTROL_DATABASE_URL` | `ZAVOD_DATABASE_URI` |

- Two Kysely instances with separate table types, so a query cannot name a table
  of the wrong database.
- No foreign key crosses. The areas are tied by dataset name (`domain.md`), and
  an account is tied to a review or position only by the string in
  `modified_by`.
- kontrol checks the columns of zavod's tables when it first uses them and
  answers 503 for the areas that need them when they have moved, or when
  `ZAVOD_DATABASE_URI` is unset: it does not own that schema, and planning
  keeps working without it. zavod stays unaware of
  kontrol's tables.

## kontrol's database

- Named `kontrol`, one per environment.
- **Prod starts as a clone of gosplan's database**; test starts empty and is
  filled by the sync, so it holds no signals. Test never gets a copy of prod's
  plan data.
- Cloning is a repeatable script: dump gosplan, restore as `kontrol`, run the
  migrations. It is run once when kontrol is first deployed and again at the
  switch, because gosplan keeps taking writes until then (`roadmap.md`).
  gosplan's database is only ever read.
- The second clone replaces the first, with one exception: kontrol's own
  accounts. The script exports `account` before it restores and merges it back
  after migrating, by email for users and by name for jobs, kontrol's roles,
  secrets and disabled flags winning. Roles granted in the UI before the switch
  therefore survive it.
- Plan data must not be edited in kontrol before the switch; it is replaced.

## One migration chain

Kysely migrations in `kontrol/migrations/`, run by `npm run migrate`:

1. gosplan's twelve migrations, carried over under their names, so a clone
   continues where it stands and an empty database is built from the start;
2. `account` from `users` (`accounts.md`);
3. the reshaping of plan and datasets (`port.md`): `plan_` prefixes, the
   dataset-to-source link moved to a table of plan's, `datasets` reduced to what
   the catalog says.

Every migration is proven from a clone of gosplan's data and from empty.

## Reviews and positions beside zavod UI

While kontrol and zavod UI run side by side, both write zavod's `review` and
`position` tables. That is safe: each write supersedes a row with a whole new
version, in one transaction, and neither tool caches rows.

## Deployment

In `operations/tf/intranet`, after gosplan's and zavod UI's definitions:

- the `kontrol` database and its user, per environment, and the secrets for both
  connection strings, the HubSpot key and portal id, the OpenAI key and an
  optional GitHub token;
- one Cloud Run service per environment;
- two jobs: migrate, run on deploy before the service rolls; sync, hourly;
- IAP on UI paths and a second backend without IAP for `/api/`.

## Open

- Whether the final dump of gosplan's database is kept indefinitely or expires.

## Verification

- Migrate from empty and from a clone; on the clone, counts of sources, signals,
  links, aliases, territories and events are equal before and after, and every
  dataset still has its source.
- Run the clone script twice in a row; the second run leaves the same result,
  and an account granted a role between the runs still holds it.
- With zavod UI and kontrol both open on one review, a save in either shows in
  the other after a reload, and the review's history holds both versions.
