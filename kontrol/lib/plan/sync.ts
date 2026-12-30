import { sql } from 'kysely'
import type { Kysely } from 'kysely'
import type { Database } from '../core/db.ts'
import { ConflictError } from '../core/errors.ts'
import { linkedDatasets } from './datasetLinks.ts'
import { recordEvents } from './events.ts'
import { HubSpotNotConfiguredError, refreshCompanies } from './hubspot.ts'
import { fetchJson } from '../core/fetch.ts'
import { GITHUB_TOKEN } from '../core/settings.ts'
import { syncCatalogs } from '../datasets/sync.ts'
import type { NewEvent } from './events.ts'
import { syncAccount } from '../core/accounts.ts'

const ISSUES_REPO = 'opensanctions/crawler-planning'
const SYNC_LOCK = 0x676f7370

export class SyncRunningError extends ConflictError {}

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
    .insertInto('plan_issue')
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
    const system = await syncAccount(trx)
    const datasets = await trx
      .selectFrom('dataset')
      .leftJoin('plan_dataset_link', 'plan_dataset_link.dataset', 'dataset.name')
      .select(['dataset.name', 'dataset.title'])
      .where('plan_dataset_link.dataset', 'is', null)
      .orderBy('dataset.name')
      .forUpdate('dataset')
      .execute()
    const events: NewEvent[] = []
    for (const dataset of datasets) {
      const source = await trx
        .insertInto('plan_source')
        .values({ name: dataset.title, stub: true, created_by: system.id })
        .returning('id')
        .executeTakeFirstOrThrow()
      await trx
        .insertInto('plan_dataset_link')
        .values({ dataset: dataset.name, source_id: source.id, linked_by: system.id, linked_at: sql<Date>`now()` })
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
      .selectFrom('plan_issue')
      .select(['number', 'title'])
      .where('source_id', 'is', null)
      .orderBy('number')
      .forUpdate()
      .execute()
    for (const issue of issues) {
      const source = await trx
        .insertInto('plan_source')
        .values({ name: issue.title, created_by: system.id })
        .returning('id')
        .executeTakeFirstOrThrow()
      await trx
        .updateTable('plan_issue')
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
    const system = await syncAccount(trx)
    const rows = await linkedDatasets(trx)
      .innerJoin('plan_source', 'plan_source.id', 'plan_dataset_link.source_id')
      .select(['plan_source.id', 'plan_source.name', 'dataset.title'])
      .where('plan_source.merged_into', 'is', null)
      .where('plan_dataset_link.source_id', 'in', (eb) =>
        eb
          .selectFrom('plan_dataset_link')
          .select('source_id')
          .groupBy('source_id')
          .having((eb) => eb.fn.countAll(), '=', 1),
      )
      .orderBy('plan_source.id')
      .forUpdate()
      .execute()
    const events: NewEvent[] = []
    for (const row of rows) {
      if (row.name === row.title) continue
      await trx.updateTable('plan_source').set({ name: row.title }).where('id', '=', row.id).execute()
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
        WHEN EXISTS (SELECT 1 FROM plan_dataset_link l JOIN dataset d ON d.name = l.dataset WHERE l.source_id = s.id AND NOT d.deprecated) THEN 'live'
        WHEN EXISTS (SELECT 1 FROM plan_dataset_link l WHERE l.source_id = s.id) THEN 'deprecated'
        WHEN EXISTS (SELECT 1 FROM plan_issue i WHERE i.source_id = s.id AND i.state = 'open') THEN 'pending'
        WHEN EXISTS (SELECT 1 FROM plan_issue i WHERE i.source_id = s.id) THEN 'closed'
        ELSE 'untracked'
      END AS new
      FROM plan_source s
      WHERE s.merged_into IS NULL ${only}
    ), changed AS (
      UPDATE plan_source s SET status = c.new
      FROM computed c
      WHERE s.id = c.id AND c.old <> c.new
      RETURNING c.id, c.old, c.new
    )
    INSERT INTO plan_event (source_id, kind, detail)
    SELECT id, 'status_changed', jsonb_build_object('from', old, 'to', new) FROM changed
  `.execute(db)
}

/** Link each source to the publisher countries of its datasets; existing territory links are never removed. */
export async function linkTerritories(db: Kysely<Database>): Promise<number> {
  return db.transaction().execute(async (trx) => {
    const system = await syncAccount(trx)
    const added = await trx
      .insertInto('plan_territory')
      .columns(['source_id', 'code', 'created_by'])
      .expression(
        linkedDatasets(trx)
          .select(['source_id', sql<string>`lower(publisher_country)`.as('code'), sql.lit(system.id).as('created_by')])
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
  let sourceQuery = db.selectFrom('plan_source').select(['id', 'name', 'search_text']).where('merged_into', 'is', null)
  let datasetQuery = linkedDatasets(db).select([
    'source_id',
    'name',
    'title',
    'publisher_name',
    'publisher_acronym',
    'url',
    'publisher_url',
  ])
  let issueQuery = db
    .selectFrom('plan_issue')
    .select(['source_id', 'title', 'body'])
    .where('source_id', 'is not', null)
  let aliasQuery = db.selectFrom('plan_alias').select(['source_id', 'alias'])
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
    await db.updateTable('plan_source').set({ search_text: text }).where('id', '=', source.id).execute()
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
export async function syncPlan(db: Kysely<Database>): Promise<SyncResult> {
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
