import { sql } from 'kysely'
import type { Kysely } from 'kysely'

export async function up(db: Kysely<any>): Promise<void> {
  await db.schema
    .createTable('users')
    .addColumn('id', 'serial', (c) => c.primaryKey())
    .addColumn('email', 'text', (c) => c.notNull().unique())
    .addColumn('api_token', 'text', (c) => c.notNull().unique())
    .addColumn('created_at', 'timestamptz', (c) => c.notNull().defaultTo(sql`now()`))
    .execute()

  await db.schema
    .createTable('sources')
    .addColumn('id', 'serial', (c) => c.primaryKey())
    .addColumn('name', 'text', (c) => c.notNull())
    .addColumn('stub', 'boolean', (c) => c.notNull().defaultTo(false))
    .addColumn('status', 'text', (c) =>
      c
        .notNull()
        .defaultTo('untracked')
        .check(sql`status IN ('live', 'deprecated', 'pending', 'closed', 'untracked')`),
    )
    .addColumn('created_at', 'timestamptz', (c) => c.notNull().defaultTo(sql`now()`))
    .addColumn('created_by', 'integer', (c) => c.notNull().references('users.id'))
    .execute()

  await db.schema
    .createTable('datasets')
    .addColumn('name', 'text', (c) => c.primaryKey())
    .addColumn('title', 'text', (c) => c.notNull())
    .addColumn('publisher_name', 'text')
    .addColumn('publisher_country', 'text')
    .addColumn('url', 'text')
    .addColumn('deprecated', 'boolean', (c) => c.notNull().defaultTo(false))
    .addColumn('first_seen_at', 'timestamptz', (c) => c.notNull().defaultTo(sql`now()`))
    .addColumn('last_seen_at', 'timestamptz', (c) => c.notNull())
    .addColumn('source_id', 'integer', (c) => c.references('sources.id'))
    .addColumn('linked_by', 'integer', (c) => c.references('users.id'))
    .addColumn('linked_at', 'timestamptz')
    .execute()

  await db.schema
    .createTable('issues')
    .addColumn('number', 'integer', (c) => c.primaryKey())
    .addColumn('title', 'text', (c) => c.notNull())
    .addColumn('state', 'text', (c) => c.notNull())
    .addColumn('labels', sql`text[]`, (c) => c.notNull().defaultTo(sql`'{}'`))
    .addColumn('github_created_at', 'timestamptz', (c) => c.notNull())
    .addColumn('github_updated_at', 'timestamptz', (c) => c.notNull())
    .addColumn('closed_at', 'timestamptz')
    .addColumn('last_seen_at', 'timestamptz', (c) => c.notNull())
    .addColumn('source_id', 'integer', (c) => c.references('sources.id'))
    .addColumn('linked_by', 'integer', (c) => c.references('users.id'))
    .addColumn('linked_at', 'timestamptz')
    .execute()

  await db.schema
    .createTable('signals')
    .addColumn('id', 'serial', (c) => c.primaryKey())
    .addColumn('source_id', 'integer', (c) => c.notNull().references('sources.id'))
    .addColumn('hubspot_company_id', 'text', (c) => c.notNull())
    .addColumn('note', 'text')
    .addColumn('created_by', 'integer', (c) => c.notNull().references('users.id'))
    .addColumn('created_at', 'timestamptz', (c) => c.notNull().defaultTo(sql`now()`))
    .execute()

  await db.schema
    .createTable('territories')
    .addColumn('source_id', 'integer', (c) => c.notNull().references('sources.id'))
    .addColumn('code', 'text', (c) => c.notNull())
    .addColumn('created_by', 'integer', (c) => c.notNull().references('users.id'))
    .addColumn('created_at', 'timestamptz', (c) => c.notNull().defaultTo(sql`now()`))
    .addPrimaryKeyConstraint('territories_pkey', ['source_id', 'code'])
    .execute()

  await db.schema.createIndex('datasets_source_id_idx').on('datasets').column('source_id').execute()
  await db.schema.createIndex('issues_source_id_idx').on('issues').column('source_id').execute()
  await db.schema.createIndex('signals_source_id_idx').on('signals').column('source_id').execute()
  await db.schema.createIndex('signals_hubspot_company_id_idx').on('signals').column('hubspot_company_id').execute()
}

export async function down(db: Kysely<any>): Promise<void> {
  for (const table of ['territories', 'signals', 'issues', 'datasets', 'sources', 'users']) {
    await db.schema.dropTable(table).execute()
  }
}
