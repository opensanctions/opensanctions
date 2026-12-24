import type { Kysely } from 'kysely'
import type { Database } from '../core/db.ts'
import { UnavailableError } from '../core/errors.ts'
import type { Company } from './schemas.ts'
import { HUBSPOT_API_KEY, HUBSPOT_PORTAL_ID } from '../core/settings.ts'

const COMPANIES_URL = 'https://api.hubapi.com/crm/v3/objects/companies'
const PROPERTIES = ['name', 'domain']

export class HubSpotNotConfiguredError extends UnavailableError {
  constructor() {
    super('HubSpot is not configured')
  }
}

interface HubSpotCompany {
  id: string
  properties: { name?: string | null; domain?: string | null }
}

async function request(url: string, init: RequestInit = {}): Promise<Response | null> {
  const key = HUBSPOT_API_KEY
  if (!key) throw new HubSpotNotConfiguredError()
  const response = await fetch(url, {
    ...init,
    headers: { Authorization: `Bearer ${key}`, 'Content-Type': 'application/json' },
    cache: 'no-store',
  })
  if (response.status === 404) return null
  if (!response.ok) throw new Error(`HubSpot request failed: ${response.status} ${response.statusText}`)
  return response
}

async function cacheCompanies(db: Kysely<Database>, results: HubSpotCompany[]): Promise<Company[]> {
  const companies = results.map((r) => ({
    id: r.id,
    name: r.properties.name || null,
    domain: r.properties.domain || null,
  }))
  if (companies.length === 0) return companies
  const now = new Date()
  await db
    .insertInto('plan_company')
    .values(companies.map((c) => ({ hubspot_id: c.id, name: c.name, domain: c.domain, fetched_at: now })))
    .onConflict((oc) =>
      oc.column('hubspot_id').doUpdateSet((eb) => ({
        name: eb.ref('excluded.name'),
        domain: eb.ref('excluded.domain'),
        fetched_at: eb.ref('excluded.fetched_at'),
      })),
    )
    .execute()
  return companies
}

/** Search HubSpot companies by free text and cache the results. */
export async function searchCompanies(db: Kysely<Database>, q: string, limit: number): Promise<Company[]> {
  const response = await request(`${COMPANIES_URL}/search`, {
    method: 'POST',
    body: JSON.stringify({ query: q, properties: PROPERTIES, limit }),
  })
  if (!response) return []
  const data = (await response.json()) as { results: HubSpotCompany[] }
  return cacheCompanies(db, data.results)
}

/** Fetch one HubSpot company by id and cache it; null if HubSpot doesn't know it. */
export async function fetchCompany(db: Kysely<Database>, id: string): Promise<Company | null> {
  const response = await request(`${COMPANIES_URL}/${encodeURIComponent(id)}?properties=${PROPERTIES.join(',')}`)
  if (!response) return null
  const [company] = await cacheCompanies(db, [(await response.json()) as HubSpotCompany])
  return company
}

/** Re-fetch every company referenced by a signal from HubSpot and update the cache; return how many came back. */
export async function refreshCompanies(db: Kysely<Database>): Promise<number> {
  const rows = await db.selectFrom('plan_signal').select('hubspot_company_id').distinct().execute()
  const ids = rows.map((r) => r.hubspot_company_id)
  let refreshed = 0
  for (let i = 0; i < ids.length; i += 100) {
    const inputs = ids.slice(i, i + 100).map((id) => ({ id }))
    const response = await request(`${COMPANIES_URL}/batch/read`, {
      method: 'POST',
      body: JSON.stringify({ properties: PROPERTIES, inputs }),
    })
    if (!response) continue
    const data = (await response.json()) as { results: HubSpotCompany[] }
    refreshed += (await cacheCompanies(db, data.results)).length
  }
  return refreshed
}

/** Find cached companies whose name or domain contains the text, without calling HubSpot. */
export async function searchCachedCompanies(db: Kysely<Database>, q: string, limit: number): Promise<Company[]> {
  const pattern = `%${q.replace(/[\\%_]/g, '\\$&')}%`
  return db
    .selectFrom('plan_company')
    .select(['hubspot_id as id', 'name', 'domain'])
    .where((eb) => eb.or([eb('name', 'ilike', pattern), eb('domain', 'ilike', pattern)]))
    .orderBy('name')
    .limit(limit)
    .execute()
}

/**
 * Find companies by name, domain or HubSpot id: up to `limit` cached matches first, then up to `limit` more from
 * HubSpot for a numeric id or text of three characters or more.
 */
export async function lookupCompanies(db: Kysely<Database>, q: string, limit: number): Promise<Company[]> {
  const cached = await searchCachedCompanies(db, q, limit)
  const byId = /^\d+$/.test(q)
  if (!byId && q.length < 3) return cached
  const live = byId ? [await fetchCompany(db, q)].filter((c) => c !== null) : await searchCompanies(db, q, limit)
  const seen = new Set(cached.map((c) => c.id))
  return [...cached, ...live.filter((c) => !seen.has(c.id))]
}

/** Link to a company record in the configured HubSpot portal, or null when no portal is configured. */
export function hubspotCompanyUrl(id: string): string | null {
  if (!HUBSPOT_PORTAL_ID) return null
  return `https://app.hubspot.com/contacts/${HUBSPOT_PORTAL_ID}/company/${encodeURIComponent(id)}`
}
