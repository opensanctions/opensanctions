import { sql } from 'kysely'
import type { Kysely } from 'kysely'
import type { Account } from '../core/db.ts'
import { ApiError, NotFoundError } from '../core/errors.ts'
import type { ZavodDatabase } from '../core/zavod.ts'
import { POSITION_COLUMNS, toPosition } from './read.ts'
import type { Position, PositionChanges } from './schemas.ts'
import { SCOPES, applyChanges } from './topics.ts'

const utcNow = sql<never>`timezone('utc', now())`

/**
 * Change how a position is categorised: decide whether it is a PEP, and set or take away topics.
 *
 * A change is applied to the position as it is now, so two people changing different topics both keep theirs. The
 * categorisation it replaces is kept as an older version; crawlers read only the newest. A position has one scope
 * at most, so setting one replaces the scope it had.
 */
export async function updatePosition(
  db: Kysely<ZavodDatabase>,
  entityId: string,
  changes: PositionChanges,
  account: Account,
): Promise<Position> {
  if ((changes.add ?? []).filter((topic) => SCOPES.includes(topic)).length > 1) {
    throw new ApiError('A position has one scope at most')
  }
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
    const next = applyChanges(current, changes)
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
