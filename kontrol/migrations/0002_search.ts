import { sql } from 'kysely'
import type { Kysely } from 'kysely'

export async function up(db: Kysely<any>): Promise<void> {
  await sql`CREATE EXTENSION IF NOT EXISTS pg_trgm`.execute(db)

  await db.schema
    .createTable('aliases')
    .addColumn('id', 'serial', (c) => c.primaryKey())
    .addColumn('source_id', 'integer', (c) => c.notNull().references('sources.id'))
    .addColumn('alias', 'text', (c) => c.notNull())
    .addColumn('created_by', 'integer', (c) => c.notNull().references('users.id'))
    .addColumn('created_at', 'timestamptz', (c) => c.notNull().defaultTo(sql`now()`))
    .addUniqueConstraint('aliases_source_id_alias_key', ['source_id', 'alias'])
    .execute()

  await db.schema.alterTable('datasets').addColumn('publisher_url', 'text').execute()
  await db.schema.alterTable('datasets').addColumn('publisher_acronym', 'text').execute()
  await db.schema.alterTable('issues').addColumn('body', 'text').execute()
  await db.schema
    .alterTable('sources')
    .addColumn('search_text', 'text', (c) => c.notNull().defaultTo(''))
    .execute()

  await db.schema
    .createIndex('sources_search_text_idx')
    .on('sources')
    .using('gin')
    .expression(sql`search_text gin_trgm_ops`)
    .execute()
}

export async function down(db: Kysely<any>): Promise<void> {
  await db.schema.dropIndex('sources_search_text_idx').execute()
  await db.schema.alterTable('sources').dropColumn('search_text').execute()
  await db.schema.alterTable('issues').dropColumn('body').execute()
  await db.schema.alterTable('datasets').dropColumn('publisher_acronym').execute()
  await db.schema.alterTable('datasets').dropColumn('publisher_url').execute()
  await db.schema.dropTable('aliases').execute()
}
