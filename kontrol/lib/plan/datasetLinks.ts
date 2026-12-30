import type { Kysely } from 'kysely'
import type { Database } from '../core/db.ts'

/**
 * Start a query over the catalogued datasets that are linked to a source.
 *
 * Planning owns the link, the datasets area the dataset; unqualified, `source_id` is the link's and every catalog
 * column the dataset's. A link to a name the catalog does not hold is left out.
 */
export function linkedDatasets(db: Kysely<Database>) {
  return db.selectFrom('plan_dataset_link').innerJoin('dataset', 'dataset.name', 'plan_dataset_link.dataset')
}
