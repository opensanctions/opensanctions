import type { Kysely } from 'kysely'
import type { Database } from '../core/db.ts'
import { fetchJson } from '../core/fetch.ts'

const CATALOG_URLS = [
  'https://data.opensanctions.org/datasets/latest/index.json',
  'https://data.opensanctions.org/datasets/latest/kyb/catalog.json',
]

interface CatalogDataset {
  name: string
  title: string
  type: string
  deprecated?: boolean
  url?: string | null
  coverage?: { start?: string | null } | null
  publisher?: {
    name?: string | null
    acronym?: string | null
    country?: string | null
    url?: string | null
  } | null
}

/** Upsert the source datasets of all catalogs and return how many were seen. */
export async function syncCatalogs(db: Kysely<Database>): Promise<number> {
  const datasets: CatalogDataset[] = []
  for (const url of CATALOG_URLS) {
    const { data } = await fetchJson<{ datasets: CatalogDataset[] }>(url)
    datasets.push(...data.datasets.filter((d) => d.type === 'source'))
  }
  if (datasets.length === 0) return 0
  const now = new Date()
  await db
    .insertInto('datasets')
    .values(
      datasets.map((d) => ({
        name: d.name,
        title: d.title,
        publisher_name: d.publisher?.name ?? null,
        publisher_country: d.publisher?.country ?? null,
        publisher_url: d.publisher?.url ?? null,
        publisher_acronym: d.publisher?.acronym ?? null,
        url: d.url ?? null,
        deprecated: d.deprecated ?? false,
        published_on: d.coverage?.start ?? null,
        last_seen_at: now,
      })),
    )
    .onConflict((oc) =>
      oc.column('name').doUpdateSet((eb) => ({
        title: eb.ref('excluded.title'),
        publisher_name: eb.ref('excluded.publisher_name'),
        publisher_country: eb.ref('excluded.publisher_country'),
        publisher_url: eb.ref('excluded.publisher_url'),
        publisher_acronym: eb.ref('excluded.publisher_acronym'),
        url: eb.ref('excluded.url'),
        deprecated: eb.ref('excluded.deprecated'),
        published_on: eb.ref('excluded.published_on'),
        last_seen_at: eb.ref('excluded.last_seen_at'),
      })),
    )
    .execute()
  return datasets.length
}
