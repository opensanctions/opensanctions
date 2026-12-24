import { sql } from 'kysely'
import type { Kysely } from 'kysely'
import type { Database, Account } from '../core/db.ts'
import { linkedDatasets } from './datasetLinks.ts'
import { recordEvents } from './events.ts'
import { ApiError, ConflictError, NotFoundError, UnavailableError } from '../core/errors.ts'
import { territoryNames } from '../core/territories.ts'
import { resolveSourceId } from './merge.ts'


export class TerritoryError extends ApiError {}
export class TerritoriesUnavailableError extends UnavailableError {}

/** List the territories of a source with their names, by code. */
export async function listTerritories(
  db: Kysely<Database>,
  sourceId: number,
): Promise<{ code: string; name: string | null }[]> {
  const rows = await db
    .selectFrom('plan_territory')
    .select('code')
    .where('source_id', '=', sourceId)
    .orderBy('code')
    .execute()
  const names = await territoryNames()
  return rows.map((t) => ({ code: t.code, name: names.get(t.code) ?? null }))
}

/** Link a source to a territory that publishes it; linking it again changes nothing. Returns the source id. */
export async function addSourceTerritory(db: Kysely<Database>, id: number, given: string, account: Account): Promise<number> {
  const code = given.trim().toLowerCase()
  const names = await territoryNames()
  if (names.size === 0) throw new TerritoriesUnavailableError('The territory list could not be loaded')
  if (!names.has(code)) throw new TerritoryError(`Unknown territory code: ${code}`)
  return db.transaction().execute(async (trx) => {
    const sourceId = await resolveSourceId(trx, id)
    if (sourceId === null) throw new NotFoundError('Source not found')
    const added = await trx
      .insertInto('plan_territory')
      .values({ source_id: sourceId, code, created_by: account.id })
      .onConflict((oc) => oc.columns(['source_id', 'code']).doNothing())
      .returning('code')
      .execute()
    await recordEvents(
      trx,
      added.map((t) => ({ source_id: sourceId, kind: 'territory_added', actor: account.id, detail: { code: t.code } })),
    )
    return sourceId
  })
}

/** Unlink a territory from a source, unless one of its datasets' publisher country would bring it back. */
export async function removeSourceTerritory(db: Kysely<Database>, id: number, given: string, account: Account): Promise<void> {
  const code = given.trim().toLowerCase()
  await db.transaction().execute(async (trx) => {
    const sourceId = await resolveSourceId(trx, id)
    if (sourceId === null) throw new NotFoundError('Source not found')
    const dataset = await linkedDatasets(trx)
      .select('name')
      .where('source_id', '=', sourceId)
      .where(sql<string>`lower(publisher_country)`, '=', code)
      .executeTakeFirst()
    if (dataset) {
      throw new ConflictError(`Dataset ${dataset.name} is published in ${code}; the sync links it from there`)
    }
    const removed = await trx
      .deleteFrom('plan_territory')
      .where('source_id', '=', sourceId)
      .where('code', '=', code)
      .returning('code')
      .executeTakeFirst()
    if (!removed) throw new NotFoundError('Territory not linked to this source')
    await recordEvents(trx, [{ source_id: sourceId, kind: 'territory_removed', actor: account.id, detail: { code } }])
  })
}
