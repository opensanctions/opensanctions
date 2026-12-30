import { sql } from 'kysely'
import type { Kysely, SelectQueryBuilder } from 'kysely'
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

function isFiltered(query: PositionListQuery): boolean {
  return Boolean(query.q || query.dataset || query.country || query.topic || query.is_pep)
}

function totalOf(facets: PositionFacets): number {
  return facets.is_pep.true + facets.is_pep.false + facets.is_pep.null
}

async function countOf(live: SelectQueryBuilder<ZavodDatabase, 'position', object>): Promise<number> {
  const { count } = await live.select((eb) => eb.fn.countAll<string>().as('count')).executeTakeFirstOrThrow()
  return Number(count)
}

/**
 * List positions as they are categorised now, in the order the query asks for.
 *
 * Counting every position is as slow as the facets are, so a caller that already holds facets passes them, and a
 * list nothing narrows takes its total from them; a narrowed list always counts its own matches.
 */
export async function listPositions(
  db: Kysely<ZavodDatabase>,
  query: PositionListQuery,
  facets?: PositionFacets,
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

  const total = facets && !isFiltered(query) ? totalOf(facets) : await countOf(live)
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
  return { total, positions: rows.map(toPosition) }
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

// Positions share a few hundred distinct lists of countries or topics, so the lists are counted as text first and
// only the distinct ones are taken apart.
const distinctLists = (column: 'countries' | 'topics') =>
  sql`SELECT ${sql.ref(column)}::text AS list, count(*) AS count FROM position WHERE deleted_at IS NULL GROUP BY 1`

/** Count positions by each value a list can be filtered on, to fill the filter menus. */
export async function countPositionFacets(db: Kysely<ZavodDatabase>): Promise<PositionFacets> {
  const live = db.selectFrom('position').where('deleted_at', 'is', null)
  const count = (eb: { fn: { countAll: <T>() => { as: (name: 'count') => any } } }) => eb.fn.countAll<string>().as('count')
  const [datasets, countries, topics, pep] = await Promise.all([
    live.select(['dataset as value', count]).groupBy('dataset').orderBy('dataset').execute(),
    sql<{ value: string; count: string }>`
      SELECT c.value, sum(lists.count) AS count
        FROM (${distinctLists('countries')}) AS lists, json_array_elements_text(lists.list::json) AS c(value)
       GROUP BY c.value
       ORDER BY c.value`.execute(db),
    sql<{ value: string | null; count: string }>`
      SELECT t.value, sum(lists.count) AS count
        FROM (${distinctLists('topics')}) AS lists
        LEFT JOIN LATERAL json_array_elements_text(lists.list::json) AS t(value) ON true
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

// Counting takes seconds over all positions, and a reviewer loads the list after every change.
const FACETS_TTL_MS = 5 * 60 * 1000

let recent: { facets: Promise<PositionFacets>; readAt: number } | null = null

/**
 * Read the position facets as they were at some point in the last five minutes, counting at most once in that time.
 *
 * For the filter menus and the total of the whole list, where a count a few changes behind does no harm. Use
 * `countPositionFacets` where the counts have to be current.
 */
export function getPositionFacets(db: Kysely<ZavodDatabase>): Promise<PositionFacets> {
  if (recent === null || Date.now() - recent.readAt > FACETS_TTL_MS) {
    const reading = { facets: countPositionFacets(db), readAt: Date.now() }
    // A failed read is not kept, so the next request tries again.
    reading.facets.catch(() => {
      if (recent === reading) recent = null
    })
    recent = reading
  }
  return recent.facets
}
