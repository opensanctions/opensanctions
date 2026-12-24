import { sql } from 'kysely'
import { vi } from 'vitest'
import type { Account } from '../lib/core/db.ts'
import { getDb } from '../lib/core/db.ts'
import { signIn } from '../lib/core/accounts.ts'
import { compareIds } from '../lib/core/nomenklatura.ts'
import type { Judgement } from '../lib/core/nomenklatura.ts'

export const db = getDb

/** A signed-in user to act as: a reader of every area, unless given other roles. */
export async function makeAccount(email = 'ada@example.org', roles?: string[]): Promise<Account> {
  const account = await signIn(getDb(), email)
  if (roles === undefined) return account
  await getDb().updateTable('account').set({ roles }).where('id', '=', account.id).execute()
  return { ...account, roles }
}

/** Insert a catalog dataset as the sync would have mirrored it, linked to a source or not. */
export async function makeDataset(
  name: string,
  fields: {
    source_id?: number
    deprecated?: boolean
    publisher_country?: string
    title?: string
    published_on?: string
    first_seen_at?: Date
  } = {},
): Promise<void> {
  await getDb()
    .insertInto('dataset')
    .values({
      name,
      title: fields.title ?? `Title of ${name}`,
      publisher_name: null,
      publisher_country: fields.publisher_country ?? null,
      publisher_url: null,
      publisher_acronym: null,
      url: null,
      deprecated: fields.deprecated ?? false,
      published_on: fields.published_on ?? null,
      first_seen_at: fields.first_seen_at,
      last_seen_at: new Date(),
    })
    .execute()
  if (fields.source_id !== undefined) {
    await getDb()
      .insertInto('plan_dataset_link')
      .values({ dataset: name, source_id: fields.source_id, linked_by: null, linked_at: null })
      .execute()
  }
}

/** Insert a planning issue as the sync would have mirrored it, linked to a source or not. */
export async function makeIssue(
  number: number,
  fields: { source_id?: number; state?: 'open' | 'closed'; title?: string; labels?: string[] } = {},
): Promise<void> {
  const now = new Date()
  await getDb()
    .insertInto('plan_issue')
    .values({
      number,
      title: fields.title ?? `Issue ${number}`,
      state: fields.state ?? 'open',
      labels: fields.labels ?? [],
      body: null,
      github_created_at: now,
      github_updated_at: now,
      closed_at: null,
      last_seen_at: now,
      source_id: fields.source_id ?? null,
      linked_by: null,
      linked_at: null,
    })
    .execute()
}

/** Cache a company, so that signals for it never call HubSpot. */
export async function makeCompany(id = '1001', name = 'Example Bank'): Promise<string> {
  await getDb().insertInto('plan_company').values({ hubspot_id: id, name, domain: null, fetched_at: new Date() }).execute()
  return id
}

/** Read a source's row. */
export function readSource(id: number) {
  return getDb().selectFrom('plan_source').selectAll().where('id', '=', id).executeTakeFirstOrThrow()
}

/** The kinds of the events recorded on a source, oldest first. */
export async function eventKinds(sourceId: number): Promise<string[]> {
  const rows = await getDb().selectFrom('plan_event').select('kind').where('source_id', '=', sourceId).orderBy('id').execute()
  return rows.map((r) => r.kind)
}

/**
 * Answer `fetch` from a map of URL prefix to JSON body; any other URL fails the test.
 *
 * The catalogs, GitHub, HubSpot and the territory list are the only things mocked.
 */
export function stubFetch(routes: Record<string, unknown>): void {
  vi.stubGlobal('fetch', async (input: RequestInfo | URL) => {
    const url = String(input)
    const match = Object.keys(routes).find((prefix) => url.startsWith(prefix))
    if (!match) throw new Error(`No fetch stub for ${url}`)
    return Response.json(routes[match])
  })
}

export const CATALOG_URL = 'https://data.opensanctions.org/datasets/latest/'
export const ISSUES_URL = 'https://api.github.com/repos/opensanctions/crawler-planning/issues'
export const TERRITORIES_URL = 'https://data.opensanctions.org/meta/territories.json'

/** Insert a stub source, as the sync makes for a dataset nobody has looked at. */
export async function makeStub(name: string, account: Account): Promise<number> {
  const { id } = await getDb()
    .insertInto('plan_source')
    .values({ name, stub: true, created_by: account.id })
    .returning('id')
    .executeTakeFirstOrThrow()
  return id
}

/** Make the territory list known, so territories can be linked. */
export function stubTerritories(): void {
  stubFetch({
    [TERRITORIES_URL]: { territories: [{ code: 'de', name: 'Germany' }, { code: 'fr', name: 'France' }] },
  })
}

/** A signal body as the API parses it. */
export function signalInput(source: number, company: string) {
  return { source, company, note: null, url: null, requested_on: null }
}

/** Insert a position as a crawler would have enrolled it, or as an older or edited version of one. */
export async function makePosition(
  entityId: string,
  fields: {
    caption?: string
    countries?: string[]
    subnational_areas?: string[] | null
    is_pep?: boolean | null
    topics?: string[]
    dataset?: string
    created_at?: string
    modified_at?: string
    superseded?: boolean
  } = {},
): Promise<void> {
  const areas = fields.subnational_areas === undefined ? [] : fields.subnational_areas
  await sql`
    INSERT INTO position (entity_id, caption, countries, subnational_areas, is_pep, topics, dataset, created_at, last_seen, modified_at, deleted_at)
    VALUES (
      ${entityId},
      ${fields.caption ?? `Position ${entityId}`},
      ${JSON.stringify(fields.countries ?? ['dk'])}::json,
      ${areas === null ? null : JSON.stringify(areas)}::json,
      ${fields.is_pep === undefined ? true : fields.is_pep},
      ${JSON.stringify(fields.topics ?? [])}::json,
      ${fields.dataset ?? 'dk_pep'},
      ${fields.created_at ?? '2026-01-01 12:00:00'}::timestamp,
      '2026-06-01 03:00:00'::timestamp,
      ${fields.modified_at ?? null}::timestamp,
      ${fields.superseded ? '2026-02-01 00:00:00' : null}::timestamp
    )`.execute(getDb())
}

/** The schema of the reviews `makeReview` inserts, shaped as pydantic writes one. */
export const REVIEW_SCHEMA = {
  $schema: 'https://json-schema.org/draft/2020-12/schema',
  $defs: { Entity: { type: 'object', properties: { name: { type: 'string' } }, required: ['name'] } },
  type: 'object',
  properties: {
    names: { type: 'array', items: { type: 'string' } },
    owner: { anyOf: [{ $ref: '#/$defs/Entity' }, { type: 'null' }], default: null },
    labels: { type: 'object', additionalProperties: { type: 'string' } },
  },
  required: ['names'],
}

/** Insert a review as a crawler run would have left it, or as an older version of one. */
export async function makeReview(
  key: string,
  fields: {
    dataset?: string
    version?: string
    accepted?: boolean
    extracted_data?: unknown
    original_extraction?: unknown
    source_value?: string
    source_url?: string | null
    modified_at?: string
    modified_by?: string
    superseded?: boolean
    entities?: string[]
  } = {},
): Promise<void> {
  const dataset = fields.dataset ?? 'xx_notices'
  const version = fields.version ?? '20260601030000-abc'
  const data = fields.extracted_data ?? { names: [key] }
  await sql`
    INSERT INTO review (key, dataset, extraction_schema, source_value, source_mime_type, source_label, source_url,
                        accepted, crawler_version, original_extraction, origin, extracted_data, last_seen_version,
                        modified_at, modified_by, deleted_at)
    VALUES (
      ${key},
      ${dataset},
      ${JSON.stringify(REVIEW_SCHEMA)}::json,
      ${fields.source_value ?? `Notice about ${key}`},
      'text/plain',
      'Notice text',
      ${fields.source_url === undefined ? null : fields.source_url},
      ${fields.accepted ?? false},
      1,
      ${JSON.stringify(fields.original_extraction ?? data)}::json,
      'gpt-test',
      ${JSON.stringify(data)}::json,
      ${version},
      ${fields.modified_at ?? '2026-06-01 03:00:00'}::timestamp,
      ${fields.modified_by ?? 'zavod'},
      ${fields.superseded ? '2026-06-02 00:00:00' : null}::timestamp
    )`.execute(getDb())
  for (const entity of fields.entities ?? []) {
    await sql`
      INSERT INTO review_entity (dataset, review_key, entity_id, last_seen_version)
      VALUES (${dataset}, ${key}, ${entity}, ${version})`.execute(getDb())
  }
}

/** Insert a row of the resolver as nomenklatura would store it: the larger ID of the pair as its target. */
export async function makeDecision(
  a: string,
  b: string,
  judgement: Judgement = 'positive',
  fields: { user?: string; created_at?: string; deleted_at?: string; score?: number } = {},
): Promise<void> {
  const [source, target] = [a, b].sort(compareIds)
  await sql`
    INSERT INTO resolver (target, source, judgement, score, "user", created_at, deleted_at)
    VALUES (
      ${target},
      ${source},
      ${judgement},
      ${fields.score ?? null},
      ${fields.user ?? 'ada@example.org'},
      ${fields.created_at ?? '2026-01-01T12:00:00'},
      ${fields.deleted_at ?? null}
    )`.execute(getDb())
}

/** Insert one statement of a source record; the property `id` stands for the record itself and when it was seen. */
export async function makeStatement(
  entityId: string,
  prop: string,
  value: string,
  fields: {
    dataset?: string
    schema?: string
    canonical_id?: string
    prop_type?: string
    lang?: string
    original_value?: string
    external?: boolean
    first_seen?: string
    last_seen?: string
  } = {},
): Promise<void> {
  const dataset = fields.dataset ?? 'xx_list'
  await sql`
    INSERT INTO statement (id, entity_id, canonical_id, prop, prop_type, schema, value, original_value, dataset, lang,
                           external, first_seen, last_seen)
    VALUES (
      ${[dataset, entityId, prop, value].join(':')},
      ${entityId},
      ${fields.canonical_id ?? entityId},
      ${prop},
      ${fields.prop_type ?? 'string'},
      ${fields.schema ?? 'Person'},
      ${value},
      ${fields.original_value ?? null},
      ${dataset},
      ${fields.lang ?? null},
      ${fields.external ?? false},
      ${fields.first_seen ?? '2026-01-01 00:00:00'}::timestamp,
      ${fields.last_seen ?? '2026-06-01 00:00:00'}::timestamp
    )`.execute(getDb())
}
