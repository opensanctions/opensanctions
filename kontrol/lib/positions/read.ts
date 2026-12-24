import { sql } from 'kysely'
import type { Kysely } from 'kysely'
import { NotFoundError } from '../core/errors.ts'
import type { ZavodDatabase } from '../core/zavod.ts'
import { NO_TOPIC } from './schemas.ts'
import type { Position, PositionFacets, PositionListQuery } from './schemas.ts'

export const POSITION_COLUMNS = [
  'entity_id',
  'caption',
  'countries',
  'subnational_areas',
  'is_pep',
  'topics',
  'dataset',
  'created_at',
  'last_seen',
  'modified_at',
  'modified_by',
] as const

type Row = Omit<Position, 'subnational_areas'> & { subnational_areas: string[] | null }

export function toPosition(row: Row): Position {
  return { ...row, subnational_areas: row.subnational_areas ?? [] }
}

/** List positions as they are categorised now, in the order the query asks for. */
export async function listPositions(
  db: Kysely<ZavodDatabase>,
  query: PositionListQuery,
): Promise<{ total: number; positions: Position[] }> {
  let live = db.selectFrom('position').where('deleted_at', 'is', null)
  if (query.q) {
    const q = query.q
    live = live.where((eb) => eb.or([eb('caption', 'ilike', `%${q}%`), eb('entity_id', '=', q)]))
  }
  if (query.dataset) live = live.where('dataset', '=', query.dataset)
  if (query.country) live = live.where(sql<boolean>`jsonb_exists(countries::jsonb, ${query.country})`)
  if (query.topic === NO_TOPIC) live = live.where(sql<boolean>`json_array_length(topics) = 0`)
  else if (query.topic) live = live.where(sql<boolean>`jsonb_exists(topics::jsonb, ${query.topic})`)
  if (query.is_pep === 'null') live = live.where('is_pep', 'is', null)
  else if (query.is_pep) live = live.where('is_pep', '=', query.is_pep === 'true')

  const { count } = await live.select((eb) => eb.fn.countAll<string>().as('count')).executeTakeFirstOrThrow()
  const selected = live.select(POSITION_COLUMNS)
  const ordered =
    query.sort === 'random'
      ? selected.orderBy(sql`random()`)
      : query.sort === 'modified' || query.sort === '-modified'
        ? selected.orderBy('modified_at', (ob) => (query.sort === 'modified' ? ob.asc() : ob.desc()).nullsLast())
        : selected.orderBy('created_at', query.sort === 'created' ? 'asc' : 'desc')
  // A change keeps a position's entity id, so positions tied in the order stay in place when one is changed.
  const rows = await ordered
    .orderBy('entity_id', 'asc')
    .limit(query.limit)
    .offset(query.offset)
    .execute()
  return { total: Number(count), positions: rows.map(toPosition) }
}

/** Read one position as it is categorised now. */
export async function getPosition(db: Kysely<ZavodDatabase>, entityId: string): Promise<Position> {
  const row = await db
    .selectFrom('position')
    .select(POSITION_COLUMNS)
    .where('entity_id', '=', entityId)
    .where('deleted_at', 'is', null)
    .orderBy('id', 'desc')
    .executeTakeFirst()
  if (!row) throw new NotFoundError('Position not found')
  return toPosition(row)
}

/** Count positions by each value a list can be filtered on, to fill the filter menus. */
export async function getPositionFacets(db: Kysely<ZavodDatabase>): Promise<PositionFacets> {
  const live = db.selectFrom('position').where('deleted_at', 'is', null)
  const count = (eb: { fn: { countAll: <T>() => { as: (name: 'count') => any } } }) => eb.fn.countAll<string>().as('count')
  const [datasets, countries, topics, pep] = await Promise.all([
    live.select(['dataset as value', count]).groupBy('dataset').orderBy('dataset').execute(),
    sql<{ value: string; count: string }>`
      SELECT c.value, count(*) AS count
        FROM position, json_array_elements_text(countries) AS c(value)
       WHERE deleted_at IS NULL
       GROUP BY c.value
       ORDER BY c.value`.execute(db),
    sql<{ value: string | null; count: string }>`
      SELECT t.value, count(*) AS count
        FROM position LEFT JOIN LATERAL json_array_elements_text(topics) AS t(value) ON true
       WHERE deleted_at IS NULL
       GROUP BY t.value
       ORDER BY t.value NULLS FIRST`.execute(db),
    live.select(['is_pep', count]).groupBy('is_pep').execute(),
  ])
  const of = (value: boolean | null) => Number(pep.find((row) => row.is_pep === value)?.count ?? 0)
  return {
    datasets: datasets.map((row) => ({ value: row.value, count: Number(row.count) })),
    countries: countries.rows.map((row) => ({ value: row.value, count: Number(row.count) })),
    topics: topics.rows.map((row) => ({ value: row.value ?? NO_TOPIC, count: Number(row.count) })),
    is_pep: { true: of(true), false: of(false), null: of(null) },
  }
}
