import type { Kysely } from 'kysely'
import type { Database, EventKind } from '../core/db.ts'
import type { SourceEvent } from './schemas.ts'

export interface NewEvent {
  source_id: number
  kind: EventKind
  actor: number | null
  detail?: Record<string, unknown>
}

/** Append events to the log; call inside the transaction that makes the change they describe. */
export async function recordEvents(db: Kysely<Database>, events: NewEvent[]): Promise<void> {
  if (events.length === 0) return
  await db
    .insertInto('events')
    .values(events.map((e) => ({ ...e, detail: JSON.stringify(e.detail ?? {}) })))
    .execute()
}

/** List the events of the given sources, newest first, with the acting account's name. */
export async function listEvents(db: Kysely<Database>, sourceIds: number[]): Promise<SourceEvent[]> {
  if (sourceIds.length === 0) return []
  return db
    .selectFrom('events')
    .leftJoin('account', 'account.id', 'events.actor')
    .select(['events.id', 'events.source_id', 'events.kind', 'account.name as actor', 'events.at', 'events.detail'])
    .where('events.source_id', 'in', sourceIds)
    .orderBy('events.at', 'desc')
    .orderBy('events.id', 'desc')
    .execute()
}

/** Load the id and name of each given source, for event snapshots. */
export async function sourceRefs(db: Kysely<Database>, ids: number[]): Promise<Map<number, { id: number; name: string }>> {
  const rows = ids.length ? await db.selectFrom('sources').select(['id', 'name']).where('id', 'in', ids).execute() : []
  return new Map(rows.map((r) => [r.id, r]))
}
