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
  'alias_removed',
  'territory_added',
  'territory_removed',
  'status_changed',
]

async function setKinds(db: Kysely<any>, kinds: string[]): Promise<void> {
  await db.schema.alterTable('events').dropConstraint('events_kind_check').execute()
  await db.schema
    .alterTable('events')
    .addCheckConstraint('events_kind_check', sql`kind IN (${sql.join(kinds.map((k) => sql.lit(k)))})`)
    .execute()
}

export async function up(db: Kysely<any>): Promise<void> {
  await setKinds(db, [...EVENT_KINDS, 'signal_changed'])
}

export async function down(db: Kysely<any>): Promise<void> {
  await db.deleteFrom('events').where('kind', '=', 'signal_changed').execute()
  await setKinds(db, EVENT_KINDS)
}
