import { sql } from 'kysely'
import type { Kysely } from 'kysely'

const EVENT_KINDS = [
  'created',
  'renamed',
  'confirmed',
  'merged_in',
  'merged_away',
  'dataset_linked',
  'dataset_unlinked',
  'issue_linked',
  'issue_unlinked',
  'signal_added',
  'signal_moved_in',
  'signal_moved_out',
  'signal_removed',
  'alias_added',
  'territory_added',
  'status_changed',
]

export async function up(db: Kysely<any>): Promise<void> {
  await db.schema
    .createTable('events')
    .addColumn('id', 'serial', (c) => c.primaryKey())
    .addColumn('source_id', 'integer', (c) => c.notNull().references('sources.id'))
    .addColumn('kind', 'text', (c) =>
      c.notNull().check(sql`kind IN (${sql.join(EVENT_KINDS.map((k) => sql.lit(k)))})`),
    )
    .addColumn('actor', 'integer', (c) => c.references('users.id'))
    .addColumn('at', 'timestamptz', (c) => c.notNull().defaultTo(sql`now()`))
    .addColumn('detail', 'jsonb', (c) => c.notNull().defaultTo(sql`'{}'`))
    .execute()
  await db.schema
    .createIndex('events_source_at_idx')
    .on('events')
    .columns(['source_id', 'at desc'])
    .execute()
  await db.schema.createIndex('sources_merged_into_idx').on('sources').column('merged_into').execute()
}

export async function down(db: Kysely<any>): Promise<void> {
  await db.schema.dropIndex('sources_merged_into_idx').execute()
  await db.schema.dropTable('events').execute()
}
