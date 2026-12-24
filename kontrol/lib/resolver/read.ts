import { sql } from 'kysely'
import type { Kysely } from 'kysely'
import { NotFoundError } from '../core/errors.ts'
import { compareIds, largestId } from '../core/nomenklatura.ts'
import type { ZavodDatabase } from '../core/zavod.ts'
import type { Decision, DecisionListQuery, Entity, EntityDecision, Member, Statement, StatementQuery } from './schemas.ts'

const DECISION_COLUMNS = ['id', 'target', 'source', 'judgement', 'score', 'user', 'created_at', 'deleted_at'] as const

const STATEMENT_COLUMNS = [
  'id',
  'entity_id',
  'canonical_id',
  'prop',
  'prop_type',
  'schema',
  'value',
  'original_value',
  'dataset',
  'origin',
  'lang',
  'external',
  'first_seen',
  'last_seen',
] as const

/** List rows of the resolver as stored: live decisions, newest first, unless the query asks otherwise. */
export async function listDecisions(db: Kysely<ZavodDatabase>, query: DecisionListQuery): Promise<Decision[]> {
  let rows = db.selectFrom('resolver').select(DECISION_COLUMNS)
  if (query.id) {
    const id = query.id
    rows = rows.where((eb) => eb.or([eb('target', '=', id), eb('source', '=', id)]))
  }
  if (query.target) rows = rows.where('target', '=', query.target)
  if (query.source) rows = rows.where('source', '=', query.source)
  if (query.user) rows = rows.where('user', '=', query.user)
  rows = query.judgement ? rows.where('judgement', '=', query.judgement) : rows.where('judgement', '!=', 'no_judgement')
  if (query.state === 'live') rows = rows.where('deleted_at', 'is', null)
  if (query.state === 'deleted') rows = rows.where('deleted_at', 'is not', null)

  const oldestFirst = query.sort === 'created' || query.sort === 'deleted'
  const column = query.sort === 'created' || query.sort === '-created' ? 'created_at' : 'deleted_at'
  // Live rows have no deletion time and come last. That is the database's own order except newest-deleted-first,
  // and asking for it anywhere else would keep the sort from reading the column's index.
  const liveLast = query.sort === '-deleted' && query.state !== 'deleted'
  return rows
    .orderBy(column, (ob) => (oldestFirst ? ob.asc() : liveLast ? ob.desc().nullsLast() : ob.desc()))
    .orderBy('created_at', oldestFirst ? 'asc' : 'desc')
    .orderBy('id', oldestFirst ? 'asc' : 'desc')
    .limit(query.limit)
    .offset(query.offset)
    .execute()
}

/** Find, for each ID, every ID joined to it by live positive decisions, itself included. */
async function clusters(db: Kysely<ZavodDatabase>, ids: string[]): Promise<Map<string, string[]>> {
  const found = new Map<string, string[]>()
  if (ids.length === 0) return found
  // Each direction of a pair is looked up by its own column, so both use an index whatever the planner makes of an OR.
  const { rows } = await sql<{ seed: string; id: string }>`
    WITH RECURSIVE member(seed, id) AS (
      SELECT s, s FROM unnest(${ids}::text[]) AS s
      UNION
      SELECT m.seed, joined.id
      FROM member m
      CROSS JOIN LATERAL (
        SELECT r.source AS id FROM resolver r
        WHERE r.target = m.id AND r.judgement = 'positive' AND r.deleted_at IS NULL
        UNION ALL
        SELECT r.target AS id FROM resolver r
        WHERE r.source = m.id AND r.judgement = 'positive' AND r.deleted_at IS NULL
      ) AS joined
    )
    SELECT seed, id FROM member`.execute(db)
  for (const row of rows) found.set(row.seed, [...(found.get(row.seed) ?? []), row.id])
  return found
}

/** Find the members of the entity an ID belongs to, refusing an ID that no decision and no statement mentions. */
async function membersOf(db: Kysely<ZavodDatabase>, id: string): Promise<string[]> {
  const members = (await clusters(db, [id])).get(id) ?? [id]
  if (members.length > 1) return members
  const decided = await db
    .selectFrom('resolver')
    .select('id')
    .where((eb) => eb.or([eb('target', '=', id), eb('source', '=', id)]))
    .where('judgement', '!=', 'no_judgement')
    .limit(1)
    .executeTakeFirst()
  if (decided) return members
  const stated = await db.selectFrom('statement').select('id').where('entity_id', '=', id).limit(1).executeTakeFirst()
  if (!stated) throw new NotFoundError(`Nothing known about ${id}`)
  return members
}

async function summaries(db: Kysely<ZavodDatabase>, ids: string[]): Promise<Member[]> {
  const rows = await db
    .selectFrom('statement')
    .select([
      'entity_id',
      sql<string>`count(*) FILTER (WHERE prop <> 'id')`.as('statements'),
      sql<string[]>`array_agg(DISTINCT schema)`.as('schemata'),
      sql<string[] | null>`array_agg(DISTINCT dataset) FILTER (WHERE dataset IS NOT NULL)`.as('datasets'),
      sql<string[]>`array_agg(DISTINCT canonical_id)`.as('loaded_as'),
      sql<Date | null>`min(first_seen) FILTER (WHERE prop = 'id')`.as('first_seen'),
      sql<Date | null>`max(last_seen) FILTER (WHERE prop = 'id')`.as('last_seen'),
    ])
    .where('entity_id', 'in', ids)
    .groupBy('entity_id')
    .execute()
  const stated = new Map(rows.map((row) => [row.entity_id, row]))
  return [...ids]
    .sort((a, b) => compareIds(b, a))
    .map((id) => {
      const row = stated.get(id)
      return {
        id,
        statements: Number(row?.statements ?? 0),
        schemata: [...(row?.schemata ?? [])].sort(),
        datasets: [...(row?.datasets ?? [])].sort(),
        first_seen: row?.first_seen ?? null,
        last_seen: row?.last_seen ?? null,
        loaded_as: [...(row?.loaded_as ?? [])].sort(),
      }
    })
}

/**
 * Read the entity an ID belongs to: its members and every decision that touches one of them.
 *
 * Any member's ID gives the same entity, so a caller compares `canonical_id` with the ID it asked for to learn
 * whether that ID stands for the entity.
 */
export async function getEntity(db: Kysely<ZavodDatabase>, id: string): Promise<Entity> {
  const ids = await membersOf(db, id)
  const inside = new Set(ids)
  const rows = await db
    .selectFrom('resolver')
    .select(['id', 'target', 'source', 'judgement', 'user', 'created_at', 'deleted_at'])
    .where((eb) => eb.or([eb('target', 'in', ids), eb('source', 'in', ids)]))
    .where('judgement', '!=', 'no_judgement')
    .orderBy('created_at', 'desc')
    .orderBy('id', 'desc')
    .execute()
  const other = (row: { target: string; source: string }) =>
    !inside.has(row.target) ? row.target : !inside.has(row.source) ? row.source : null
  const outside = [...new Set(rows.map(other).filter((o): o is string => o !== null))]
  const [members, theirs] = await Promise.all([summaries(db, ids), clusters(db, outside)])
  const decisions: EntityDecision[] = rows.map((row) => {
    const otherId = other(row)
    return { ...row, other_id: otherId, other_canonical_id: otherId === null ? null : largestId(theirs.get(otherId) ?? [otherId]) }
  })
  return { id, canonical_id: largestId(ids), members, decisions }
}

/** Read what every record of an entity says, record by record, optionally only one dataset or one property. */
export async function listEntityStatements(db: Kysely<ZavodDatabase>, id: string, query: StatementQuery): Promise<Statement[]> {
  const ids = await membersOf(db, id)
  let rows = db.selectFrom('statement').select(STATEMENT_COLUMNS).where('entity_id', 'in', ids).where('prop', '!=', 'id')
  if (query.dataset) rows = rows.where('dataset', '=', query.dataset)
  if (query.prop) rows = rows.where('prop', '=', query.prop)
  const text = (a: string | null, b: string | null) => ((a ?? '') < (b ?? '') ? -1 : (a ?? '') > (b ?? '') ? 1 : 0)
  // Ordered here and not by the database, whose collation would not put the records in the resolver's order.
  return (await rows.execute()).sort(
    (a, b) =>
      compareIds(b.entity_id, a.entity_id) ||
      text(a.prop, b.prop) ||
      text(a.dataset, b.dataset) ||
      text(a.value, b.value) ||
      text(a.id, b.id),
  )
}
