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
    .insertInto('plan_event')
    .values(events.map((e) => ({ ...e, detail: JSON.stringify(e.detail ?? {}) })))
    .execute()
}

/** List the events of the given sources, newest first, with the acting account's name. */
export async function listEvents(db: Kysely<Database>, sourceIds: number[]): Promise<SourceEvent[]> {
  if (sourceIds.length === 0) return []
  return db
    .selectFrom('plan_event')
    .leftJoin('account', 'account.id', 'plan_event.actor')
    .select(['plan_event.id', 'plan_event.source_id', 'plan_event.kind', 'account.name as actor', 'plan_event.at', 'plan_event.detail'])
    .where('plan_event.source_id', 'in', sourceIds)
    .orderBy('plan_event.at', 'desc')
    .orderBy('plan_event.id', 'desc')
    .execute()
}

/** Load the id and name of each given source, for event snapshots. */
export async function sourceRefs(db: Kysely<Database>, ids: number[]): Promise<Map<number, { id: number; name: string }>> {
  const rows = ids.length ? await db.selectFrom('plan_source').select(['id', 'name']).where('id', 'in', ids).execute() : []
  return new Map(rows.map((r) => [r.id, r]))
}
