import { sql } from 'kysely'
import type { Kysely } from 'kysely'
import { ISSUE_URL } from './constants.ts'
import type { Database, SourceStatus } from '../core/db.ts'
import { listEvents } from './events.ts'
import type {
  DeliveredDataset,
  SourceDetail,
  SourceFacets,
  SourceListItem,
  SourceListQuery,
  SourceSummary,
  UnlinkedDataset,
} from './schemas.ts'
import { DEFAULT_SORT } from './sourcesHref.ts'
import { selectSignals } from './signals.ts'
import { listTerritories } from './territories.ts'

interface SourceRow {
  id: number
  name: string
  status: SourceStatus
  stub: boolean
  score?: number
}

/** Attach dataset names, issues and signal counts to source rows, keeping their order. */
export async function summarizeSources(db: Kysely<Database>, rows: SourceRow[]): Promise<SourceSummary[]> {
  if (rows.length === 0) return []
  const ids = rows.map((r) => r.id)
  const datasets = await db
    .selectFrom('datasets')
    .select(['source_id', 'name'])
    .where('source_id', 'in', ids)
    .orderBy('name')
    .execute()
  const issues = await db
    .selectFrom('issues')
    .select(['source_id', 'number', 'title', 'state'])
    .where('source_id', 'in', ids)
    .orderBy('number')
    .execute()
  const signals = await db
    .selectFrom('signals')
    .select(['source_id', sql<number>`count(*)::int`.as('count')])
    .where('source_id', 'in', ids)
    .groupBy('source_id')
    .execute()
  return rows.map((row) => ({
    ...row,
    signals: signals.find((s) => s.source_id === row.id)?.count ?? 0,
    datasets: datasets.filter((d) => d.source_id === row.id).map((d) => d.name),
    issues: issues
      .filter((i) => i.source_id === row.id)
      .map((i) => ({ number: i.number, title: i.title, state: i.state, url: `${ISSUE_URL}${i.number}` })),
  }))
}

/** Summarise one source by id, as every source mutation returns it. */
export async function getSourceSummary(db: Kysely<Database>, id: number): Promise<SourceSummary> {
  const row = await db
    .selectFrom('sources')
    .select(['id', 'name', 'status', 'stub'])
    .where('id', '=', id)
    .executeTakeFirstOrThrow()
  const [summary] = await summarizeSources(db, [row])
  return summary
}

/** Find sources whose search text contains a fuzzy match for the query. */
export async function lookupSources(db: Kysely<Database>, q: string, limit: number): Promise<SourceSummary[]> {
  const rows = await db
    .selectFrom('sources')
    .select(['id', 'name', 'status', 'stub', sql<number>`word_similarity(${q}, search_text)`.as('score')])
    .where('merged_into', 'is', null)
    .where(sql<boolean>`${q} <% search_text`)
    .orderBy('score', 'desc')
    .orderBy('id')
    .limit(limit)
    .execute()
  return summarizeSources(db, rows)
}

const SIMILAR_MIN_SCORE = 0.1

/**
 * List other sources sharing rare search terms with a source, as merge candidates; null if the source doesn't exist.
 *
 * Scores are the cosine of the sources' term sets, each term weighted by its inverse document frequency across
 * unmerged sources, so boilerplate words like "list" or "members" count for little.
 */
export async function similarSources(
  db: Kysely<Database>,
  sourceId: number,
  limit: number,
): Promise<SourceSummary[] | null> {
  const source = await db.selectFrom('sources').select('id').where('id', '=', sourceId).executeTakeFirst()
  if (!source) return null
  const { rows } = await sql<SourceRow & { score: number }>`
    with terms as (
      select id, w from sources, unnest(tsvector_to_array(search_terms)) w
      where merged_into is null and length(w) > 1
    ),
    df as (select w, ln((select count(distinct id) from terms)::float / count(*)) idf from terms group by w),
    weighted as (select id, w, idf from terms join df using (w)),
    norm as (select id, sqrt(sum(idf * idf)) n from weighted group by id)
    select s.id, s.name, s.status, s.stub, sum(t.idf * t.idf) / (nt.n * nc.n) as score
    from weighted t
    join weighted c on c.w = t.w and c.id <> t.id
    join norm nt on nt.id = t.id
    join norm nc on nc.id = c.id
    join sources s on s.id = c.id
    where t.id = ${sourceId}
    group by s.id, nt.n, nc.n
    having sum(t.idf * t.idf) / (nt.n * nc.n) >= ${SIMILAR_MIN_SCORE}
    order by score desc, s.id
    limit ${limit}
  `.execute(db)
  return summarizeSources(db, rows)
}

export const PAGE_SIZE = 50

/** List unmerged sources: filtered, ranked by match or signal count, one page at a time. */
export async function listSources(
  db: Kysely<Database>,
  filter: SourceListQuery,
): Promise<{ rows: SourceListItem[]; total: number }> {
  let query = db.selectFrom('sources').where('merged_into', 'is', null)
  if (filter.status.length) query = query.where('status', 'in', filter.status)
  if (filter.stub !== undefined) query = query.where('stub', '=', filter.stub)
  if (filter.label.length) {
    const labels = filter.label
    query = query.where((eb) =>
      eb.exists(
        eb
          .selectFrom('issues')
          .select(sql`1`.as('one'))
          .whereRef('issues.source_id', '=', 'sources.id')
          .where(sql<boolean>`issues.labels && ${labels}::text[]`),
      ),
    )
  }
  if (filter.territory.length) {
    const codes = filter.territory
    query = query.where((eb) =>
      eb.exists(
        eb
          .selectFrom('territories')
          .select(sql`1`.as('one'))
          .whereRef('territories.source_id', '=', 'sources.id')
          .where('territories.code', 'in', codes),
      ),
    )
  }
  if (filter.q) query = query.where(sql<boolean>`${filter.q} <% search_text`)

  const { total } = await query.select(sql<number>`count(*)::int`.as('total')).executeTakeFirstOrThrow()
  let ranked = query.select([
    'id',
    'name',
    'status',
    'stub',
    sql<number>`(SELECT count(*) FROM signals WHERE signals.source_id = sources.id)::int`.as('signals'),
    sql<string | null>`(SELECT min(d.published_on) FROM datasets d WHERE d.source_id = sources.id)`.as('published'),
    // Two lookups rather than one with OR, so each can use events_source_at_idx.
    sql<Date | null>`greatest(
      (SELECT max(e.at) FROM events e WHERE e.source_id = sources.id),
      (SELECT max(e.at) FROM events e JOIN sources m ON m.id = e.source_id WHERE m.merged_into = sources.id)
    )`.as('updated'),
  ])
  const sort = filter.sort ?? (filter.q ? undefined : DEFAULT_SORT)
  if (sort) {
    const descending = sort.startsWith('-')
    const column = sql.ref(sort.replace(/^-/, ''))
    ranked = ranked.orderBy(column, (ob) => (descending ? ob.desc() : ob.asc()).nullsLast())
  } else {
    ranked = ranked.orderBy(sql`word_similarity(${filter.q}, search_text)`, 'desc').orderBy('signals', 'desc')
  }
  const rows = await ranked.orderBy('name').orderBy('id').limit(filter.limit).offset(filter.offset).execute()
  if (rows.length === 0) return { rows: [], total }

  const ids = rows.map((r) => r.id)
  const issues = await db
    .selectFrom('issues')
    .select(['source_id', 'number', 'title', 'state', 'labels'])
    .where('source_id', 'in', ids)
    .orderBy('number')
    .execute()
  const datasets = await db
    .selectFrom('datasets')
    .select(['source_id', 'name'])
    .where('source_id', 'in', ids)
    .orderBy('name')
    .execute()
  const territories = await db
    .selectFrom('territories')
    .select(['source_id', 'code'])
    .where('source_id', 'in', ids)
    .orderBy('code')
    .execute()

  return {
    total,
    rows: rows.map((row) => ({
      ...row,
      datasets: datasets.filter((d) => d.source_id === row.id).map((d) => d.name),
      issues: issues
        .filter((i) => i.source_id === row.id)
        .map((i) => ({ number: i.number, title: i.title, state: i.state, labels: i.labels, url: `${ISSUE_URL}${i.number}` })),
      territories: territories.filter((t) => t.source_id === row.id).map((t) => t.code),
    })),
  }
}

function unlinkedDatasets(db: Kysely<Database>) {
  return db
    .selectFrom('datasets')
    .innerJoin('sources', 'sources.id', 'datasets.source_id')
    .where('sources.stub', '=', true)
    .where('sources.merged_into', 'is', null)
}

function selectUnlinked(db: Kysely<Database>) {
  return unlinkedDatasets(db).select([
    'datasets.name',
    'datasets.title',
    'datasets.publisher_name',
    'datasets.publisher_country',
    'datasets.deprecated',
    'datasets.first_seen_at',
    'sources.id as source_id',
  ])
}

/** List the catalog datasets whose source is still a stub, newest first: the catalog linking queue. */
export async function listUnlinkedDatasets(
  db: Kysely<Database>,
  { limit, offset }: { limit: number; offset: number },
): Promise<{ rows: UnlinkedDataset[]; total: number }> {
  const total = await unlinkedCount(db)
  const rows = await selectUnlinked(db)
    .orderBy('datasets.first_seen_at', 'desc')
    .orderBy('datasets.name')
    .limit(limit)
    .offset(offset)
    .execute()
  return { rows, total }
}

/** Return one dataset from the catalog linking queue, or null if its source is no longer a stub. */
export async function getUnlinkedDataset(db: Kysely<Database>, name: string): Promise<UnlinkedDataset | null> {
  const row = await selectUnlinked(db)
    .where('datasets.name', '=', name)
    .executeTakeFirst()
  return row ?? null
}

/** Count the catalog datasets whose source is still a stub. */
export async function unlinkedCount(db: Kysely<Database>): Promise<number> {
  const { count } = await unlinkedDatasets(db).select(sql<number>`count(*)::int`.as('count')).executeTakeFirstOrThrow()
  return count
}

/**
 * List requested, non-deprecated datasets published in the last days, newest first, with the customers who asked;
 * each customer carries the link of its latest signal that has one.
 */
export async function deliveredDatasets(db: Kysely<Database>, days: number): Promise<DeliveredDataset[]> {
  const rows = await db
    .selectFrom('datasets')
    .innerJoin('sources', 'sources.id', 'datasets.source_id')
    .select(['datasets.name', 'datasets.title', 'datasets.published_on', 'sources.id as source_id', 'sources.name as source_name'])
    .where('datasets.deprecated', '=', false)
    .where('datasets.published_on', '>=', sql<string>`current_date - ${days}::int`)
    .where((eb) => eb.exists(eb.selectFrom('signals').whereRef('signals.source_id', '=', 'sources.id')))
    .orderBy('datasets.published_on', 'desc')
    .orderBy('datasets.name')
    .execute()
  const ids = [...new Set(rows.map((r) => r.source_id))]
  const signals =
    ids.length === 0
      ? []
      : await db
          .selectFrom('signals')
          .leftJoin('companies', 'companies.hubspot_id', 'signals.hubspot_company_id')
          .select(['signals.source_id', 'signals.hubspot_company_id as id', 'companies.name', 'signals.url'])
          .where('signals.source_id', 'in', ids)
          .orderBy('signals.requested_on')
          .orderBy('signals.id')
          .execute()
  return rows.map((row) => {
    const own = signals.filter((s) => s.source_id === row.source_id)
    const customers = new Map<string, { id: string; name: string | null; url: string | null }>()
    for (const s of own) customers.set(s.id, { id: s.id, name: s.name, url: s.url ?? customers.get(s.id)?.url ?? null })
    return {
      name: row.name,
      title: row.title,
      published_on: row.published_on as string,
      source: { id: row.source_id, name: row.source_name },
      signals: own.length,
      customers: [...customers.values()],
    }
  })
}

/** Count unmerged sources by status. */
async function statusCounts(db: Kysely<Database>): Promise<{ status: SourceStatus; count: number }[]> {
  return db
    .selectFrom('sources')
    .select(['status', sql<number>`count(*)::int`.as('count')])
    .where('merged_into', 'is', null)
    .groupBy('status')
    .execute()
}

/** Count the unmerged sources whose issues carry each crawler-planning label, most used first. */
async function labelCounts(db: Kysely<Database>): Promise<{ name: string; count: number }[]> {
  const rows = await sql<{ name: string; count: number }>`
    SELECT label AS name, count(DISTINCT s.id)::int AS count
    FROM sources s JOIN issues i ON i.source_id = s.id, unnest(i.labels) AS label
    WHERE s.merged_into IS NULL
    GROUP BY label
    ORDER BY count DESC, name`.execute(db)
  return rows.rows
}

/** Count the unmerged sources published in each territory, most used first. */
async function territoryCounts(db: Kysely<Database>): Promise<{ code: string; count: number }[]> {
  return db
    .selectFrom('territories')
    .innerJoin('sources', 'sources.id', 'territories.source_id')
    .where('sources.merged_into', 'is', null)
    .select(['territories.code', sql<number>`count(DISTINCT sources.id)::int`.as('count')])
    .groupBy('territories.code')
    .orderBy('count', 'desc')
    .orderBy('territories.code')
    .execute()
}

/** Count all sources by status, issue label and territory, with the linking queue length and last sync. */
export async function sourceFacets(db: Kysely<Database>): Promise<SourceFacets> {
  const [statuses, labels, territories, unlinked, synced_at] = await Promise.all([
    statusCounts(db),
    labelCounts(db),
    territoryCounts(db),
    unlinkedCount(db),
    lastSync(db),
  ])
  return { statuses, labels, territories, unlinked, synced_at }
}

/** Return when the catalog was last synced, or null if it never was. */
export async function lastSync(db: Kysely<Database>): Promise<Date | null> {
  const row = await db
    .selectFrom('datasets')
    .select((eb) => eb.fn.max('last_seen_at').as('at'))
    .executeTakeFirst()
  return row?.at ?? null
}

/**
 * Assemble everything known about a source from the database alone.
 *
 * Returns `{ redirect }` for a source merged into another, and null for an unknown id.
 */
export async function getSourceView(
  db: Kysely<Database>,
  id: number,
): Promise<SourceDetail | { redirect: number } | null> {
  const source = await db
    .selectFrom('sources')
    .select(['id', 'name', 'status', 'stub', 'created_at', 'merged_into'])
    .where('id', '=', id)
    .executeTakeFirst()
  if (!source) return null
  if (source.merged_into !== null) return { redirect: source.merged_into }

  const issues = await db
    .selectFrom('issues')
    .select(['number', 'title', 'state', 'labels', 'github_updated_at'])
    .where('source_id', '=', id)
    .orderBy('number', 'desc')
    .execute()
  const datasets = await db
    .selectFrom('datasets')
    .leftJoin('account', 'account.id', 'datasets.linked_by')
    .select([
      'datasets.name',
      'datasets.title',
      'datasets.publisher_name',
      'datasets.deprecated',
      'datasets.published_on',
      'account.name as linked_by',
      'datasets.linked_at',
    ])
    .where('datasets.source_id', '=', id)
    .orderBy('datasets.name')
    .execute()
  const signals = await selectSignals(db)
    .where('signals.source_id', '=', id)
    .orderBy('signals.requested_on', 'desc')
    .orderBy('signals.id', 'desc')
    .execute()
  const territories = await listTerritories(db, id)
  const aliases = await db.selectFrom('aliases').select('alias').where('source_id', '=', id).orderBy('alias').execute()
  const merged = await db
    .selectFrom('sources')
    .select(['id', 'name'])
    .where('merged_into', '=', id)
    .orderBy('id')
    .execute()

  return {
    source: {
      id: source.id,
      name: source.name,
      status: source.status,
      stub: source.stub,
      created_at: source.created_at,
      published: datasets.reduce<string | null>(
        (first, d) => (d.published_on && (!first || d.published_on < first) ? d.published_on : first),
        null,
      ),
    },
    issues: issues.map((i) => ({ ...i, url: `${ISSUE_URL}${i.number}` })),
    datasets,
    signals: signals.map((s) => ({
      id: s.id,
      company: { id: s.hubspot_company_id, name: s.company_name, domain: s.company_domain },
      note: s.note,
      url: s.url,
      requested_on: s.requested_on,
      created_by: s.created_by,
    })),
    territories,
    aliases: aliases.map((a) => a.alias),
    merged,
    events: await listEvents(db, [id, ...merged.map((m) => m.id)]),
  }
}
