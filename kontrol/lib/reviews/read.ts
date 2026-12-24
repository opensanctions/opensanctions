import { sql } from 'kysely'
import type { Kysely } from 'kysely'
import type { Account } from '../core/db.ts'
import { NotFoundError } from '../core/errors.ts'
import type { ZavodDatabase } from '../core/zavod.ts'
import type { Review, ReviewDatasetStats, ReviewListQuery, ReviewRow } from './schemas.ts'

const ROW_COLUMNS = [
  'key',
  'accepted',
  'modified_at',
  'modified_by',
  'source_url',
  'source_label',
  'extracted_data',
] as const

/** The newest run of a dataset that asked for any review: lists, counts and the next review cover only that run. */
function latestVersion(db: Kysely<ZavodDatabase>, dataset: string) {
  return db
    .selectFrom('review')
    .select((eb) => eb.fn.max('last_seen_version').as('version'))
    .where('dataset', '=', dataset)
    .where('deleted_at', 'is', null)
}

/** Count, per dataset, the reviews its latest run asked for and how many are still to do; most to do first. */
export async function listReviewDatasets(db: Kysely<ZavodDatabase>): Promise<ReviewDatasetStats[]> {
  const { rows } = await sql<{ dataset: string; total: string; todo: string }>`
    SELECT r.dataset, count(*) AS total, count(*) FILTER (WHERE NOT r.accepted) AS todo
      FROM review r
      JOIN (SELECT dataset, max(last_seen_version) AS version FROM review WHERE deleted_at IS NULL GROUP BY dataset) latest
        ON latest.dataset = r.dataset AND latest.version = r.last_seen_version
     WHERE r.deleted_at IS NULL
     GROUP BY r.dataset
     ORDER BY todo DESC, r.dataset`.execute(db)
  return rows.map((row) => {
    const total = Number(row.total)
    const todo = Number(row.todo)
    return { dataset: row.dataset, total, todo, accepted: total - todo }
  })
}

/** List the reviews a dataset's latest run asked for, without their source documents. */
export async function listReviews(
  db: Kysely<ZavodDatabase>,
  dataset: string,
  query: ReviewListQuery,
): Promise<{ total: number; reviews: ReviewRow[] }> {
  let live = db
    .selectFrom('review')
    .where('dataset', '=', dataset)
    .where('deleted_at', 'is', null)
    .where('last_seen_version', '=', latestVersion(db, dataset))
  if (query.status) live = live.where('accepted', '=', query.status === 'accepted')
  for (const word of (query.q ?? '').split(/\s+/).filter(Boolean)) {
    const pattern = `%${word.replace(/[\\%_]/g, '\\$&')}%`
    live = live.where((eb) =>
      eb.or([
        eb('source_value', 'ilike', pattern),
        eb('source_url', 'ilike', pattern),
        eb('modified_by', 'ilike', pattern),
        sql<boolean>`original_extraction::text ILIKE ${pattern}`,
        sql<boolean>`extracted_data::text ILIKE ${pattern}`,
      ]),
    )
  }

  const { count } = await live.select((eb) => eb.fn.countAll<string>().as('count')).executeTakeFirstOrThrow()
  let ordered = live.select(ROW_COLUMNS)
  if (query.sort === 'random') {
    ordered = ordered.orderBy(sql`random()`)
  } else {
    if (query.sort === undefined) ordered = ordered.orderBy('accepted', 'asc')
    ordered = ordered.orderBy('modified_at', query.sort === '-modified' ? 'desc' : 'asc').orderBy('key', 'asc')
  }
  const rows = await ordered
    .limit(query.limit)
    .offset(query.offset)
    .execute()
  return { total: Number(count), reviews: rows as ReviewRow[] }
}

/** Read one review as it stands, with its source document and the entities made from it. */
export async function getReview(db: Kysely<ZavodDatabase>, dataset: string, key: string): Promise<Review> {
  const row = await db
    .selectFrom('review')
    .select([
      ...ROW_COLUMNS,
      'dataset',
      'source_value',
      'source_mime_type',
      'extraction_schema',
      'original_extraction',
      'origin',
      'last_seen_version',
    ])
    .where('dataset', '=', dataset)
    .where('key', '=', key)
    .where('deleted_at', 'is', null)
    .orderBy('id', 'desc')
    .executeTakeFirst()
  if (!row) throw new NotFoundError('Review not found')
  const [latest, entities] = await Promise.all([
    latestVersion(db, dataset).executeTakeFirstOrThrow(),
    db
      .selectFrom('review_entity')
      .select('entity_id')
      .where('dataset', '=', dataset)
      .where('review_key', '=', key)
      .where('last_seen_version', '=', row.last_seen_version)
      .orderBy('entity_id')
      .execute(),
  ])
  return {
    ...(row as typeof row & Pick<Review, 'extracted_data' | 'extraction_schema' | 'original_extraction'>),
    current: row.last_seen_version === latest.version,
    related_entities: entities.map((entity) => entity.entity_id),
  }
}

/**
 * Find the review to do after a given one, or the first to do when none is given; null when none is left.
 *
 * Each account walks a dataset's reviews in an order of its own, so two reviewers rarely meet on one review, and a
 * review skipped comes back only after all the others.
 */
export async function getNextReview(
  db: Kysely<ZavodDatabase>,
  dataset: string,
  after: string | undefined,
  account: Pick<Account, 'name'>,
): Promise<string | null> {
  const place = (key: unknown) => sql<string>`md5(${account.name} || ${key})`
  const next = await db
    .selectFrom('review')
    .select('key')
    .where('dataset', '=', dataset)
    .where('deleted_at', 'is', null)
    .where('accepted', '=', false)
    .where('last_seen_version', '=', latestVersion(db, dataset))
    .$if(after !== undefined, (query) => query.orderBy(sql`${place(sql.ref('key'))} > ${place(after)}`, 'desc'))
    .orderBy(place(sql.ref('key')))
    .limit(1)
    .executeTakeFirst()
  return next?.key ?? null
}
