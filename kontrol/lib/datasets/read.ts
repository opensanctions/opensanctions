import type { Kysely } from 'kysely'
import type { Database } from '../core/db.ts'
import { NotFoundError } from '../core/errors.ts'
import type { Dataset } from './schemas.ts'

/** Load what the catalog says about a dataset, by name. */
export async function getDataset(db: Kysely<Database>, name: string): Promise<Dataset> {
  const dataset = await db
    .selectFrom('datasets')
    .select(['name', 'title', 'publisher_name', 'publisher_country', 'url', 'deprecated', 'published_on'])
    .where('name', '=', name)
    .executeTakeFirst()
  if (!dataset) throw new NotFoundError('Dataset not found')
  return dataset
}
