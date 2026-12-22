import { sql } from 'kysely'
import type { Kysely } from 'kysely'
import type { Database } from './db.ts'
import { ConflictError } from './errors.ts'
import { recordEvents } from './events.ts'
import { HubSpotNotConfiguredError, refreshCompanies } from './hubspot.ts'
import { GITHUB_TOKEN } from './settings.ts'
import type { NewEvent } from './events.ts'
import { ensureUser } from './users.ts'

const CATALOG_URLS = [
  'https://data.opensanctions.org/datasets/latest/index.json',
  'https://data.opensanctions.org/datasets/latest/kyb/catalog.json',
]
const ISSUES_REPO = 'opensanctions/crawler-planning'
export const SYSTEM_USER_EMAIL = 'system@gosplan'
const SYNC_LOCK = 0x676f7370

export class SyncRunningError extends ConflictError {}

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

interface GitHubIssue {
  number: number
  title: string
  state: string
  labels: { name: string }[]
  body: string | null
  created_at: string
  updated_at: string
  closed_at: string | null
  pull_request?: unknown
}

async function fetchJson<T>(url: string, headers: Record<string, string> = {}): Promise<{ data: T; response: Response }> {
  const response = await fetch(url, { headers, cache: 'no-store' })
  if (!response.ok) {
    throw new Error(`Fetching ${url} failed: ${response.status} ${response.statusText}`)
  }
  return { data: (await response.json()) as T, response }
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

async function fetchIssues(token: string | undefined): Promise<GitHubIssue[]> {
  const headers: Record<string, string> = {
    Accept: 'application/vnd.github+json',
    'X-GitHub-Api-Version': '2022-11-28',
  }
  if (token) headers.Authorization = `Bearer ${token}`
  const issues: GitHubIssue[] = []
  let url: string | null = `https://api.github.com/repos/${ISSUES_REPO}/issues?state=all&per_page=100`
  while (url) {
    const { data, response }: { data: GitHubIssue[]; response: Response } = await fetchJson<GitHubIssue[]>(url, headers)
    issues.push(...data.filter((i) => !i.pull_request))
    url = response.headers.get('link')?.match(/<([^>]+)>;\s*rel="next"/)?.[1] ?? null
  }
  return issues
}

/** Upsert all crawler-planning issues and return how many were seen; the token only raises the rate limit. */
export async function syncIssues(db: Kysely<Database>, token?: string): Promise<number> {
  const issues = await fetchIssues(token)
  if (issues.length === 0) return 0
  const now = new Date()
  await db
    .insertInto('issues')
    .values(
      issues.map((i) => ({
        number: i.number,
        title: i.title,
        state: i.state,
        labels: i.labels.map((l) => l.name),
        body: i.body,
        github_created_at: new Date(i.created_at),
        github_updated_at: new Date(i.updated_at),
        closed_at: i.closed_at ? new Date(i.closed_at) : null,
        last_seen_at: now,
      })),
    )
    .onConflict((oc) =>
      oc.column('number').doUpdateSet((eb) => ({
        title: eb.ref('excluded.title'),
        state: eb.ref('excluded.state'),
        labels: eb.ref('excluded.labels'),
        body: eb.ref('excluded.body'),
        github_created_at: eb.ref('excluded.github_created_at'),
        github_updated_at: eb.ref('excluded.github_updated_at'),
        closed_at: eb.ref('excluded.closed_at'),
        last_seen_at: eb.ref('excluded.last_seen_at'),
      })),
    )
    .execute()
  return issues.length
}

/** Create and link a source for every unlinked dataset (as a stub) and issue, named after its title. */
export async function createMissingSources(db: Kysely<Database>): Promise<{ datasets: number; issues: number }> {
  return db.transaction().execute(async (trx) => {
    const system = await ensureUser(trx, SYSTEM_USER_EMAIL)
    const datasets = await trx
      .selectFrom('datasets')
      .select(['name', 'title'])
      .where('source_id', 'is', null)
      .orderBy('name')
      .forUpdate()
      .execute()
    const events: NewEvent[] = []
    for (const dataset of datasets) {
      const source = await trx
        .insertInto('sources')
        .values({ name: dataset.title, stub: true, created_by: system.id })
        .returning('id')
        .executeTakeFirstOrThrow()
      await trx
        .updateTable('datasets')
        .set({ source_id: source.id, linked_by: system.id, linked_at: sql<Date>`now()` })
        .where('name', '=', dataset.name)
        .execute()
      events.push(
        { source_id: source.id, kind: 'created', actor: system.id, detail: { name: dataset.title, stub: true } },
        {
          source_id: source.id,
          kind: 'dataset_linked',
          actor: system.id,
          detail: { dataset: dataset.name, title: dataset.title, from: null },
        },
      )
    }
    const issues = await trx
      .selectFrom('issues')
      .select(['number', 'title'])
      .where('source_id', 'is', null)
      .orderBy('number')
      .forUpdate()
      .execute()
    for (const issue of issues) {
      const source = await trx
        .insertInto('sources')
        .values({ name: issue.title, created_by: system.id })
        .returning('id')
        .executeTakeFirstOrThrow()
      await trx
        .updateTable('issues')
        .set({ source_id: source.id, linked_by: system.id, linked_at: sql<Date>`now()` })
        .where('number', '=', issue.number)
        .execute()
      events.push(
        { source_id: source.id, kind: 'created', actor: system.id, detail: { name: issue.title, stub: false } },
        {
          source_id: source.id,
          kind: 'issue_linked',
          actor: system.id,
          detail: { number: issue.number, title: issue.title, from: null },
        },
      )
    }
    await recordEvents(trx, events)
    return { datasets: datasets.length, issues: issues.length }
  })
}

/** Rename each unmerged source with exactly one linked dataset after that dataset's title; return how many changed. */
export async function nameAfterDatasets(db: Kysely<Database>): Promise<number> {
  return db.transaction().execute(async (trx) => {
    const system = await ensureUser(trx, SYSTEM_USER_EMAIL)
    const rows = await trx
      .selectFrom('datasets')
      .innerJoin('sources', 'sources.id', 'datasets.source_id')
      .select(['sources.id', 'sources.name', 'datasets.title'])
      .where('sources.merged_into', 'is', null)
      .where('datasets.source_id', 'in', (eb) =>
        eb
          .selectFrom('datasets')
          .select('source_id')
          .where('source_id', 'is not', null)
          .groupBy('source_id')
          .having((eb) => eb.fn.countAll(), '=', 1),
      )
      .orderBy('sources.id')
      .forUpdate()
      .execute()
    const events: NewEvent[] = []
    for (const row of rows) {
      if (row.name === row.title) continue
      await trx.updateTable('sources').set({ name: row.title }).where('id', '=', row.id).execute()
      events.push({ source_id: row.id, kind: 'renamed', actor: system.id, detail: { from: row.name, to: row.title } })
    }
    await recordEvents(trx, events)
    return events.length
  })
}

/**
 * Recompute the status of the given sources, or of all unmerged sources, from their linked datasets and issues,
 * logging each change as a `status_changed` event with no actor.
 */
async function updateSourceStatuses(db: Kysely<Database>, sourceIds?: number[]): Promise<void> {
  if (sourceIds && sourceIds.length === 0) return
  const only = sourceIds ? sql`AND s.id IN (${sql.join(sourceIds)})` : sql``
  await sql`
    WITH computed AS (
      SELECT s.id, s.status AS old, CASE
        WHEN EXISTS (SELECT 1 FROM datasets d WHERE d.source_id = s.id AND NOT d.deprecated) THEN 'live'
        WHEN EXISTS (SELECT 1 FROM datasets d WHERE d.source_id = s.id) THEN 'deprecated'
        WHEN EXISTS (SELECT 1 FROM issues i WHERE i.source_id = s.id AND i.state = 'open') THEN 'pending'
        WHEN EXISTS (SELECT 1 FROM issues i WHERE i.source_id = s.id) THEN 'closed'
        ELSE 'untracked'
      END AS new
      FROM sources s
      WHERE s.merged_into IS NULL ${only}
    ), changed AS (
      UPDATE sources s SET status = c.new
      FROM computed c
      WHERE s.id = c.id AND c.old <> c.new
      RETURNING c.id, c.old, c.new
    )
    INSERT INTO events (source_id, kind, detail)
    SELECT id, 'status_changed', jsonb_build_object('from', old, 'to', new) FROM changed
  `.execute(db)
}

/** Link each source to the publisher countries of its datasets; existing territory links are never removed. */
export async function linkTerritories(db: Kysely<Database>): Promise<number> {
  return db.transaction().execute(async (trx) => {
    const system = await ensureUser(trx, SYSTEM_USER_EMAIL)
    const added = await trx
      .insertInto('territories')
      .columns(['source_id', 'code', 'created_by'])
      .expression(
        trx
          .selectFrom('datasets')
          .select(['source_id', sql<string>`lower(publisher_country)`.as('code'), sql.lit(system.id).as('created_by')])
          .where('source_id', 'is not', null)
          .where('publisher_country', 'is not', null)
          .distinct(),
      )
      .onConflict((oc) => oc.columns(['source_id', 'code']).doNothing())
      .returning(['source_id', 'code'])
      .execute()
    await recordEvents(
      trx,
      added.map((t) => ({ source_id: t.source_id, kind: 'territory_added', actor: system.id, detail: { code: t.code } })),
    )
    return added.length
  })
}

function hostname(url: string | null): string | null {
  if (!url) return null
  try {
    return new URL(url).hostname.toLowerCase().replace(/^www\./, '')
  } catch {
    return null
  }
}

function bodyHostnames(body: string | null): (string | null)[] {
  return (body?.match(/https?:\/\/[^\s<>()[\]"'`]+/g) ?? []).map(hostname)
}

/** Rebuild the search text of the given sources (default: all) and store it where it changed. */
async function updateSearchText(db: Kysely<Database>, sourceIds?: number[]): Promise<void> {
  if (sourceIds && sourceIds.length === 0) return
  let sourceQuery = db.selectFrom('sources').select(['id', 'name', 'search_text']).where('merged_into', 'is', null)
  let datasetQuery = db
    .selectFrom('datasets')
    .select(['source_id', 'name', 'title', 'publisher_name', 'publisher_acronym', 'url', 'publisher_url'])
    .where('source_id', 'is not', null)
  let issueQuery = db
    .selectFrom('issues')
    .select(['source_id', 'title', 'body'])
    .where('source_id', 'is not', null)
  let aliasQuery = db.selectFrom('aliases').select(['source_id', 'alias'])
  if (sourceIds) {
    sourceQuery = sourceQuery.where('id', 'in', sourceIds)
    datasetQuery = datasetQuery.where('source_id', 'in', sourceIds)
    issueQuery = issueQuery.where('source_id', 'in', sourceIds)
    aliasQuery = aliasQuery.where('source_id', 'in', sourceIds)
  }
  const sources = await sourceQuery.orderBy('id').execute()
  const datasets = await datasetQuery.orderBy('name').execute()
  const issues = await issueQuery.orderBy('number').execute()
  const aliases = await aliasQuery.orderBy('id').execute()

  const parts = new Map<number, (string | null)[]>()
  for (const source of sources) parts.set(source.id, [source.name])
  for (const d of datasets) {
    parts
      .get(d.source_id!)
      ?.push(d.name, d.title, d.publisher_name, d.publisher_acronym, hostname(d.url), hostname(d.publisher_url))
  }
  for (const i of issues) parts.get(i.source_id!)?.push(i.title, ...bodyHostnames(i.body))
  for (const a of aliases) parts.get(a.source_id)?.push(a.alias)

  for (const source of sources) {
    const values = parts.get(source.id)!.map((p) => p?.trim().toLowerCase()).filter((p): p is string => !!p)
    const text = [...new Set(values)].join('\n')
    if (text === source.search_text) continue
    await db.updateTable('sources').set({ search_text: text }).where('id', '=', source.id).execute()
  }
}

/** Recompute the derived status and search text of the given unmerged sources, or of all of them. */
export async function refreshSources(db: Kysely<Database>, ids?: number[]): Promise<void> {
  await updateSourceStatuses(db, ids)
  await updateSearchText(db, ids)
}

export interface SyncResult {
  datasets: number
  issues: number
  created: { datasets: number; issues: number }
}

/** Run the whole sync on one connection, refusing to start while another sync holds the lock. */
export async function runSync(db: Kysely<Database>): Promise<SyncResult> {
  return db.connection().execute(async (conn) => {
    const { rows } = await sql<{ locked: boolean }>`SELECT pg_try_advisory_lock(${SYNC_LOCK}) AS locked`.execute(conn)
    if (!rows[0].locked) throw new SyncRunningError('A sync is already running')
    try {
      const datasets = await syncCatalogs(conn)
      const issues = await syncIssues(conn, GITHUB_TOKEN)
      try {
        await refreshCompanies(conn)
      } catch (error) {
        if (!(error instanceof HubSpotNotConfiguredError)) throw error
      }
      const created = await createMissingSources(conn)
      await nameAfterDatasets(conn)
      await linkTerritories(conn)
      await refreshSources(conn)
      return { datasets, issues, created }
    } finally {
      await sql`SELECT pg_advisory_unlock(${SYNC_LOCK})`.execute(conn)
    }
  })
}
