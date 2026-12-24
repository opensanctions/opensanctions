import { isDeepStrictEqual } from 'node:util'
import { sql } from 'kysely'
import type { Kysely } from 'kysely'
import type { Account } from '../core/db.ts'
import { ApiError, NotFoundError } from '../core/errors.ts'
import type { ZavodDatabase } from '../core/zavod.ts'
import { getReview } from './read.ts'
import type { Review, ReviewChanges } from './schemas.ts'
import { validateExtraction } from './validate.ts'

const utcNow = sql<never>`timezone('utc', now())`

/**
 * Correct a review's extraction, accept it, or take its acceptance back; only what the changes name is touched.
 *
 * The crawler uses an accepted extraction on its next run, so a correction must match the review's schema. The
 * review it replaces is kept as an older version. The last save wins: nothing checks what the caller had read.
 */
export async function updateReview(
  db: Kysely<ZavodDatabase>,
  dataset: string,
  key: string,
  changes: ReviewChanges,
  account: Account,
): Promise<Review> {
  return db.transaction().execute(async (trx) => {
    // Taken before reading, so a save waiting on another sees the version that one wrote.
    await sql`SELECT pg_advisory_xact_lock(hashtext(${`review:${dataset}:${key}`}))`.execute(trx)
    const live = await trx
      .selectFrom('review')
      .select(['id', 'accepted', 'extracted_data', 'extraction_schema'])
      .where('dataset', '=', dataset)
      .where('key', '=', key)
      .where('deleted_at', 'is', null)
      .orderBy('id', 'desc')
      .forUpdate()
      .execute()
    if (live.length === 0) throw new NotFoundError('Review not found')
    const current = live[0]
    if (changes.extracted_data !== undefined) {
      const problems = validateExtraction(current.extraction_schema, changes.extracted_data)
      if (problems.length > 0) throw new ApiError(`Field extracted_data does not match the schema: ${problems.join('; ')}`)
    }
    const accepted = changes.accepted ?? current.accepted
    const data = changes.extracted_data ?? current.extracted_data
    if (accepted === current.accepted && isDeepStrictEqual(data, current.extracted_data)) {
      return getReview(trx, dataset, key)
    }

    await trx
      .updateTable('review')
      .set({ deleted_at: utcNow })
      .where('id', 'in', live.map((row) => row.id))
      .execute()
    // The crawler's columns are copied in SQL, so no JSON is reformatted and no time passes through a JS date.
    await trx
      .insertInto('review')
      .columns([
        'key',
        'dataset',
        'extraction_schema',
        'source_value',
        'source_mime_type',
        'source_label',
        'source_url',
        'crawler_version',
        'original_extraction',
        'origin',
        'last_seen_version',
        'extracted_data',
        'accepted',
        'modified_at',
        'modified_by',
      ])
      .expression((eb) =>
        eb
          .selectFrom('review')
          .select([
            'key',
            'dataset',
            'extraction_schema',
            'source_value',
            'source_mime_type',
            'source_label',
            'source_url',
            'crawler_version',
            'original_extraction',
            'origin',
            'last_seen_version',
            sql<string>`${JSON.stringify(data)}::json`.as('extracted_data'),
            sql<boolean>`${accepted}::boolean`.as('accepted'),
            utcNow.as('modified_at'),
            sql<string>`${account.name}`.as('modified_by'),
          ])
          .where('id', '=', current.id),
      )
      .execute()
    return getReview(trx, dataset, key)
  })
}
