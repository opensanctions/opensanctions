import { sql } from 'kysely'
import type { Kysely } from 'kysely'
import type { Database, User } from './db.ts'
import { recordEvents } from './events.ts'
import { ApiError, ConflictError, NotFoundError, UnavailableError } from './errors.ts'
import { resolveSourceId } from './merge.ts'

const TERRITORIES_URL = 'https://data.opensanctions.org/meta/territories.json'
const DAY = 24 * 60 * 60

export class TerritoryError extends ApiError {}
export class TerritoriesUnavailableError extends UnavailableError {}

/** Map territory codes (as used by the catalog's publisher countries) to their names, cached for a day. */
export async function territoryNames(): Promise<Map<string, string>> {
  const response = await fetch(TERRITORIES_URL, { next: { revalidate: DAY } })
  if (!response.ok) return new Map()
  const { territories } = (await response.json()) as { territories: { code: string; name: string }[] }
  return new Map(territories.map((t) => [t.code, t.name]))
}

/** List the territories of a source with their names, by code. */
export async function listTerritories(
  db: Kysely<Database>,
  sourceId: number,
): Promise<{ code: string; name: string | null }[]> {
  const rows = await db
    .selectFrom('territories')
    .select('code')
    .where('source_id', '=', sourceId)
    .orderBy('code')
    .execute()
  const names = await territoryNames()
  return rows.map((t) => ({ code: t.code, name: names.get(t.code) ?? null }))
}

/** Link a source to a territory that publishes it; linking it again changes nothing. Returns the source id. */
export async function addTerritory(db: Kysely<Database>, id: number, code: string, user: User): Promise<number> {
  const names = await territoryNames()
  if (names.size === 0) throw new TerritoriesUnavailableError('The territory list could not be loaded')
  if (!names.has(code)) throw new TerritoryError(`Unknown territory code: ${code}`)
  return db.transaction().execute(async (trx) => {
    const sourceId = await resolveSourceId(trx, id)
    if (sourceId === null) throw new NotFoundError('Source not found')
    const added = await trx
      .insertInto('territories')
      .values({ source_id: sourceId, code, created_by: user.id })
      .onConflict((oc) => oc.columns(['source_id', 'code']).doNothing())
      .returning('code')
      .execute()
    await recordEvents(
      trx,
      added.map((t) => ({ source_id: sourceId, kind: 'territory_added', actor: user.id, detail: { code: t.code } })),
    )
    return sourceId
  })
}

/** Unlink a territory from a source, unless one of its datasets' publisher country would bring it back. */
export async function removeTerritory(db: Kysely<Database>, id: number, code: string, user: User): Promise<void> {
  await db.transaction().execute(async (trx) => {
    const sourceId = await resolveSourceId(trx, id)
    if (sourceId === null) throw new NotFoundError('Source not found')
    const dataset = await trx
      .selectFrom('datasets')
      .select('name')
      .where('source_id', '=', sourceId)
      .where(sql<string>`lower(publisher_country)`, '=', code)
      .executeTakeFirst()
    if (dataset) {
      throw new ConflictError(`Dataset ${dataset.name} is published in ${code}; the sync links it from there`)
    }
    const removed = await trx
      .deleteFrom('territories')
      .where('source_id', '=', sourceId)
      .where('code', '=', code)
      .returning('code')
      .executeTakeFirst()
    if (!removed) throw new NotFoundError('Territory not linked to this source')
    await recordEvents(trx, [{ source_id: sourceId, kind: 'territory_removed', actor: user.id, detail: { code } }])
  })
}
