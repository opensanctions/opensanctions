import type { Kysely } from 'kysely'

export async function up(db: Kysely<any>): Promise<void> {
  await db.schema.alterTable('signals').addColumn('url', 'text').execute()
  await db.schema.createIndex('signals_url_idx').on('signals').column('url').execute()
}

export async function down(db: Kysely<any>): Promise<void> {
  await db.schema.dropIndex('signals_url_idx').execute()
  await db.schema.alterTable('signals').dropColumn('url').execute()
}
