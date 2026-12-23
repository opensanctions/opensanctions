import { sql } from 'kysely'
import type { Kysely } from 'kysely'
import type { Account } from '../core/db.ts'
import { ApiError, NotFoundError } from '../core/errors.ts'
import type { ZavodDatabase } from '../core/zavod.ts'
import { POSITION_COLUMNS, toPosition } from './read.ts'
import type { Position, PositionChanges } from './schemas.ts'
import { SCOPES, TOPIC_CODES } from './topics.ts'

const utcNow = sql<never>`timezone('utc', now())`

const MANAGED: readonly string[] = TOPIC_CODES

/**
 * The topics a position has once a change names them, or an `ApiError` if it may not.
 *
 * Topics the position already has are always accepted, so what was read can be sent back: that covers topics from
 * its crawler, which are kept whether named or not, and a second scope from before positions had one at most.
 */
function nextTopics(current: string[], named: string[]): string[] {
  const foreign = current.filter((topic) => !MANAGED.includes(topic))
  const unknown = named.filter((topic) => !MANAGED.includes(topic) && !foreign.includes(topic))
  if (unknown.length > 0) throw new ApiError(`A topic is one of ${MANAGED.join(', ')}`)
  const managed = [...new Set(named.filter((topic) => MANAGED.includes(topic)))]
  const scopes = managed.filter((topic) => SCOPES.includes(topic))
  if (scopes.length > 1 && scopes.some((scope) => !current.includes(scope))) {
    throw new ApiError('A position has one scope at most')
  }
  return [...foreign, ...managed]
}

/**
 * Change how a position is categorised: decide whether it is a PEP, and say which topics it has.
 *
 * The topics named replace the ones it had, so of two changes to its topics the later one holds. The categorisation
 * a change replaces is kept as an older version; crawlers read only the newest.
 */
export async function updatePosition(
  db: Kysely<ZavodDatabase>,
  entityId: string,
  changes: PositionChanges,
  account: Account,
): Promise<Position> {
  return db.transaction().execute(async (trx) => {
    // Taken before reading, so a change waiting on another sees the version that one wrote.
    await sql`SELECT pg_advisory_xact_lock(hashtext(${`position:${entityId}`}))`.execute(trx)
    const live = await trx
      .selectFrom('position')
      .select(['id', ...POSITION_COLUMNS])
      .where('entity_id', '=', entityId)
      .where('deleted_at', 'is', null)
      .orderBy('id', 'desc')
      .forUpdate()
      .execute()
    if (live.length === 0) throw new NotFoundError('Position not found')
    const current = live[0]
    const next = {
      is_pep: changes.is_pep === undefined ? current.is_pep : changes.is_pep,
      topics: changes.topics === undefined ? current.topics : nextTopics(current.topics, changes.topics),
    }
    const same =
      next.is_pep === current.is_pep &&
      next.topics.length === current.topics.length &&
      next.topics.every((topic) => current.topics.includes(topic))
    if (same && live.length === 1) {
      const { id: _id, ...unchanged } = current
      return toPosition(unchanged)
    }

    await trx
      .updateTable('position')
      .set({ deleted_at: utcNow })
      .where('id', 'in', live.map((row) => row.id))
      .execute()
    // The crawler's own times are copied in SQL, so they never pass through a JS date and its time zone.
    const { id } = await trx
      .insertInto('position')
      .columns([
        'entity_id',
        'caption',
        'countries',
        'subnational_areas',
        'dataset',
        'created_at',
        'last_seen',
        'is_pep',
        'topics',
        'modified_at',
        'modified_by',
      ])
      .expression((eb) =>
        eb
          .selectFrom('position')
          .select([
            'entity_id',
            'caption',
            'countries',
            'subnational_areas',
            'dataset',
            'created_at',
            'last_seen',
            sql<boolean | null>`${next.is_pep}::boolean`.as('is_pep'),
            sql<string>`${JSON.stringify(next.topics)}::json`.as('topics'),
            utcNow.as('modified_at'),
            sql<string>`${account.name}`.as('modified_by'),
          ])
          .where('id', '=', current.id),
      )
      .returning('id')
      .executeTakeFirstOrThrow()
    const saved = await trx.selectFrom('position').select(POSITION_COLUMNS).where('id', '=', id).executeTakeFirstOrThrow()
    return toPosition(saved)
  })
}
