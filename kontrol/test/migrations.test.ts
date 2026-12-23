import { sql } from 'kysely'
import { expect, test } from 'vitest'
import { digest } from '../lib/core/accounts.ts'
import { connect, createDatabase, dropDatabase, migrate } from './database.ts'

test('migrating a gosplan database keeps its tokens, links and history', async () => {
  const name = `kontrol_test_migration_${process.pid}`
  const db = connect(await createDatabase(name))
  try {
    await migrate(db, '0012_signed_in_at')
    await sql`
      INSERT INTO users (id, email, api_token) VALUES
        (1, 'system@gosplan', 'never-used'), (2, 'ada@example.org', 'adas-token'), (3, 'grace@example.org', 'graces-token');
      SELECT setval('users_id_seq', 3);
      INSERT INTO sources (id, name, stub, created_by) VALUES (1, 'XX List', true, 1), (2, 'Idea', false, 2);
      SELECT setval('sources_id_seq', 2);
      INSERT INTO datasets (name, title, deprecated, last_seen_at, source_id, linked_by, linked_at) VALUES
        ('xx_list', 'XX List', false, now(), 1, 1, '2026-01-02T03:04:05Z'),
        ('unlinked', 'Not linked yet', false, now(), NULL, NULL, NULL);
      INSERT INTO issues (number, title, state, labels, github_created_at, github_updated_at, last_seen_at, source_id, linked_by)
        VALUES (7, 'Add it', 'open', '{}', now(), now(), now(), 2, 2);
      INSERT INTO companies (hubspot_id, name, fetched_at) VALUES ('1001', 'Example Bank', now());
      INSERT INTO signals (source_id, hubspot_company_id, created_by) VALUES (2, '1001', 3);
      INSERT INTO aliases (source_id, alias, created_by) VALUES (1, 'xx blacklist', 2);
      INSERT INTO territories (source_id, code, created_by) VALUES (1, 'xx', 1);
      INSERT INTO events (source_id, kind, actor, detail) VALUES (1, 'created', 1, '{}'), (2, 'created', 2, '{}');
    `.execute(db)

    await migrate(db)

    const accounts = await sql<{ id: number; kind: string; name: string; email: string | null; secret: string | null; roles: string[] }>`
      SELECT id, kind, name, email, secret, roles FROM account ORDER BY id
    `.execute(db)
    expect(accounts.rows).toEqual([
      { id: 1, kind: 'job', name: 'sync', email: null, secret: null, roles: ['plan-editor'] },
      { id: 2, kind: 'user', name: 'ada@example.org', email: 'ada@example.org', secret: digest('adas-token'), roles: ['plan-viewer', 'data-viewer', 'plan-editor'] },
      { id: 3, kind: 'user', name: 'grace@example.org', email: 'grace@example.org', secret: digest('graces-token'), roles: ['plan-viewer', 'data-viewer', 'plan-editor'] },
    ])

    const links = await sql`SELECT dataset, source_id, linked_by, linked_at FROM plan_dataset_link`.execute(db)
    expect(links.rows).toEqual([
      { dataset: 'xx_list', source_id: 1, linked_by: 1, linked_at: new Date('2026-01-02T03:04:05Z') },
    ])

    const counts = await sql<Record<string, number>>`
      SELECT (SELECT count(*)::int FROM dataset) AS dataset, (SELECT count(*)::int FROM plan_source) AS source,
        (SELECT count(*)::int FROM plan_issue) AS issue, (SELECT count(*)::int FROM plan_signal) AS signal,
        (SELECT count(*)::int FROM plan_company) AS company, (SELECT count(*)::int FROM plan_alias) AS alias,
        (SELECT count(*)::int FROM plan_territory) AS territory, (SELECT count(*)::int FROM plan_event) AS event
    `.execute(db)
    expect(counts.rows[0]).toEqual({ dataset: 2, source: 2, issue: 1, signal: 1, company: 1, alias: 1, territory: 1, event: 2 })

    const added = await sql<{ id: number; terms: string }>`
      INSERT INTO plan_source (name, created_by, search_text) VALUES ('New', 2, 'narnia register')
      RETURNING id, search_terms::text AS terms
    `.execute(db)
    expect(added.rows[0]).toMatchObject({ id: 3, terms: expect.stringContaining('narnia') })

    const leftovers = await sql<{ name: string }>`
      SELECT name FROM (
        SELECT c.relname AS name FROM pg_class c
        WHERE c.relnamespace = 'public'::regnamespace AND c.relkind IN ('r', 'i', 'S')
        UNION ALL
        SELECT conname FROM pg_constraint WHERE connamespace = 'public'::regnamespace
      ) named
      WHERE name ~ '^(users|sources|datasets|issues|signals|companies|aliases|territories|events)(_|$)'
    `.execute(db)
    expect(leftovers.rows).toEqual([])
  } finally {
    await db.destroy()
    await dropDatabase(name)
  }
})
