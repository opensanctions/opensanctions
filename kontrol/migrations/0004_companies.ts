import { sql } from 'kysely'
import type { Kysely } from 'kysely'

export async function up(db: Kysely<any>): Promise<void> {
  await db.schema
    .createTable('companies')
    .addColumn('hubspot_id', 'text', (c) => c.primaryKey())
    .addColumn('name', 'text')
    .addColumn('domain', 'text')
    .addColumn('fetched_at', 'timestamptz', (c) => c.notNull())
    .execute()

  await db.schema
    .alterTable('signals')
    .addColumn('requested_on', 'date', (c) => c.notNull().defaultTo(sql`current_date`))
    .execute()
}

export async function down(db: Kysely<any>): Promise<void> {
  await db.schema.alterTable('signals').dropColumn('requested_on').execute()
  await db.schema.dropTable('companies').execute()
}
