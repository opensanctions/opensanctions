import type { Kysely } from 'kysely'
import type { Database, Account } from '../core/db.ts'
import { ApiError, NotFoundError } from '../core/errors.ts'
import { recordEvents, sourceRefs } from './events.ts'
import type { SourceSummary } from './schemas.ts'
import { getSourceSummary } from './sources.ts'
import { refreshSources } from './sync.ts'

export class MergeError extends ApiError {}

/** Return the id of the source that `id` now lives on, following a merge; null if unknown. */
export async function resolveSourceId(db: Kysely<Database>, id: number): Promise<number | null> {
  const source = await db.selectFrom('plan_source').select(['id', 'merged_into']).where('id', '=', id).executeTakeFirst()
  if (!source) return null
  return source.merged_into ?? source.id
}

/** Merge the given sources into the target, moving all their links, and leave tombstones behind. */
export async function mergeSources(
  db: Kysely<Database>,
  targetId: number,
  sourceIds: number[],
  account: Account,
): Promise<SourceSummary> {
  if (sourceIds.length === 0) throw new MergeError('No sources to merge')
  if (sourceIds.includes(targetId)) throw new MergeError('Cannot merge a source into itself')
  const ids = [...new Set(sourceIds)]
  await db.transaction().execute(async (trx) => {
    const rows = await trx
      .selectFrom('plan_source')
      .select(['id', 'merged_into'])
      .where('id', 'in', [targetId, ...ids])
      .forUpdate()
      .execute()
    if (!rows.some((r) => r.id === targetId)) throw new NotFoundError('Source not found')
    if (rows.length !== ids.length + 1) throw new MergeError('Unknown source')
    if (rows.some((r) => r.merged_into !== null)) throw new MergeError('Source is already merged')

    const now = new Date()
    for (const table of ['plan_dataset_link', 'plan_issue'] as const) {
      await trx
        .updateTable(table)
        .set({ source_id: targetId, linked_by: account.id, linked_at: now })
        .where('source_id', 'in', ids)
        .execute()
    }
    await trx.updateTable('plan_signal').set({ source_id: targetId }).where('source_id', 'in', ids).execute()

    const territories = await trx.selectFrom('plan_territory').selectAll().where('source_id', 'in', ids).execute()
    if (territories.length > 0) {
      await trx
        .insertInto('plan_territory')
        .values(territories.map((t) => ({ ...t, source_id: targetId })))
        .onConflict((oc) => oc.columns(['source_id', 'code']).doNothing())
        .execute()
      await trx.deleteFrom('plan_territory').where('source_id', 'in', ids).execute()
    }
    const aliases = await trx
      .selectFrom('plan_alias')
      .select(['alias', 'created_by', 'created_at'])
      .where('source_id', 'in', ids)
      .execute()
    if (aliases.length > 0) {
      await trx
        .insertInto('plan_alias')
        .values(aliases.map((a) => ({ ...a, source_id: targetId })))
        .onConflict((oc) => oc.columns(['source_id', 'alias']).doNothing())
        .execute()
      await trx.deleteFrom('plan_alias').where('source_id', 'in', ids).execute()
    }

    await trx
      .updateTable('plan_source')
      .set({ merged_into: targetId, merged_by: account.id, merged_at: now, search_text: '' })
      .where('id', 'in', ids)
      .execute()
    await trx.updateTable('plan_source').set({ merged_into: targetId }).where('merged_into', 'in', ids).execute()
    await trx.updateTable('plan_source').set({ stub: false }).where('id', '=', targetId).execute()
    const refs = await sourceRefs(trx, [targetId, ...ids])
    await recordEvents(
      trx,
      ids.flatMap((id) => [
        { source_id: targetId, kind: 'merged_in' as const, actor: account.id, detail: { source: refs.get(id) } },
        { source_id: id, kind: 'merged_away' as const, actor: account.id, detail: { into: refs.get(targetId) } },
      ]),
    )
    await refreshSources(trx, [targetId])
  })
  return getSourceSummary(db, targetId)
}

/** Mark a stub as a real source in its own right, without merging it; confirming a non-stub changes nothing. */
export async function confirmSource(db: Kysely<Database>, id: number, account: Account): Promise<SourceSummary> {
  const sourceId = await db.transaction().execute(async (trx) => {
    const sourceId = await resolveSourceId(trx, id)
    if (sourceId === null) throw new NotFoundError('Source not found')
    const confirmed = await trx
      .updateTable('plan_source')
      .set({ stub: false })
      .where('id', '=', sourceId)
      .where('stub', '=', true)
      .where('merged_into', 'is', null)
      .returning('id')
      .execute()
    await recordEvents(
      trx,
      confirmed.map((s) => ({ source_id: s.id, kind: 'confirmed', actor: account.id })),
    )
    return sourceId
  })
  return getSourceSummary(db, sourceId)
}
