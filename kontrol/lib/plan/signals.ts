import { sql } from 'kysely'
import type { Kysely, Updateable } from 'kysely'
import type { z } from 'zod'
import { DATASET_URL } from '../datasets/constants.ts'
import { ISSUE_URL } from './constants.ts'
import type { Database, SignalTable, Account } from '../core/db.ts'
import { linkedDatasets } from './datasetLinks.ts'
import { fetchCompany } from './hubspot.ts'
import type { Company, Customer, CustomerDetail, Signal, SignalBody, SignalChangesBody, SignalPage } from './schemas.ts'
import { recordEvents, sourceRefs } from './events.ts'
import { NotFoundError } from '../core/errors.ts'
import { resolveSourceId } from './merge.ts'
import { summarizeSources } from './sources.ts'
import { refreshSources } from './sync.ts'

export interface SignalFilter {
  url?: string
  company?: string
  source?: number
  since?: string
}

/** Return the cached company, fetching it from HubSpot if it isn't cached yet. */
async function ensureCompany(db: Kysely<Database>, companyId: string): Promise<Company> {
  const cached = await db
    .selectFrom('plan_company')
    .select(['hubspot_id as id', 'name', 'domain'])
    .where('hubspot_id', '=', companyId)
    .executeTakeFirst()
  const company = cached ?? (await fetchCompany(db, companyId))
  if (!company) throw new NotFoundError('Company not found')
  return company
}

/** Select signals joined to their source, cached company and the accounts that recorded and last changed them. */
export function selectSignals(db: Kysely<Database>) {
  return db
    .selectFrom('plan_signal')
    .innerJoin('plan_source', 'plan_source.id', 'plan_signal.source_id')
    .innerJoin('account as creator', 'creator.id', 'plan_signal.created_by')
    .leftJoin('account as updater', 'updater.id', 'plan_signal.updated_by')
    .leftJoin('plan_company', 'plan_company.hubspot_id', 'plan_signal.hubspot_company_id')
    .select([
      'plan_signal.id',
      'plan_signal.hubspot_company_id',
      'plan_signal.note',
      'plan_signal.url',
      'plan_signal.requested_on',
      'plan_signal.created_at',
      'plan_signal.updated_at',
      'creator.name as created_by',
      'updater.name as updated_by',
      'plan_company.name as company_name',
      'plan_company.domain as company_domain',
      'plan_source.id as source_id',
      'plan_source.name as source_name',
      'plan_source.status as source_status',
      'plan_source.stub as source_stub',
    ])
}

type SignalRow = Awaited<ReturnType<ReturnType<typeof selectSignals>['executeTakeFirstOrThrow']>>

/** Turn signal rows into API signals, summarising each distinct source once. */
async function toSignals(db: Kysely<Database>, rows: SignalRow[]): Promise<Signal[]> {
  const sources = new Map(
    rows.map((r) => [r.source_id, { id: r.source_id, name: r.source_name, status: r.source_status, stub: r.source_stub }]),
  )
  const summaries = new Map((await summarizeSources(db, [...sources.values()])).map((s) => [s.id, s]))
  return rows.map((row) => ({
    id: row.id,
    source: summaries.get(row.source_id)!,
    company: { id: row.hubspot_company_id, name: row.company_name, domain: row.company_domain },
    note: row.note,
    url: row.url,
    requested_on: row.requested_on,
    created_by: row.created_by,
    created_at: row.created_at,
    updated_by: row.updated_by,
    updated_at: row.updated_at,
  }))
}

/** Load a signal with its source, its cached company and the accounts that recorded and last changed it. */
async function getSignal(db: Kysely<Database>, id: number): Promise<Signal> {
  const row = await selectSignals(db).where('plan_signal.id', '=', id).executeTakeFirst()
  if (!row) throw new NotFoundError('Signal not found')
  const [signal] = await toSignals(db, [row])
  return signal
}

/** List signals matching the filter, newest request first, one page at a time. */
export async function listSignals(
  db: Kysely<Database>,
  filter: SignalFilter,
  limit: number,
  offset: number,
): Promise<SignalPage> {
  let query = selectSignals(db)
  if (filter.url) query = query.where('plan_signal.url', '=', filter.url)
  if (filter.company) query = query.where('plan_signal.hubspot_company_id', '=', filter.company)
  if (filter.source !== undefined) {
    const sourceId = (await resolveSourceId(db, filter.source)) ?? filter.source
    query = query.where('plan_signal.source_id', '=', sourceId)
  }
  if (filter.since) query = query.where('plan_signal.requested_on', '>=', filter.since)
  const { total } = await query
    .clearSelect()
    .select(sql<number>`count(*)::int`.as('total'))
    .executeTakeFirstOrThrow()
  const rows = await query
    .orderBy('plan_signal.requested_on', 'desc')
    .orderBy('plan_signal.id', 'desc')
    .limit(limit)
    .offset(offset)
    .execute()
  return { total, limit, offset, signals: await toSignals(db, rows) }
}

/** Record that a HubSpot company asked for a source, fetching the company from HubSpot if it isn't cached. */
export async function createSignal(
  db: Kysely<Database>,
  input: z.output<typeof SignalBody>,
  account: Account,
): Promise<Signal> {
  return db.transaction().execute(async (trx) => {
    const resolvedId = await resolveSourceId(trx, input.source)
    if (resolvedId === null) throw new NotFoundError('Source not found')
    const company = await ensureCompany(trx, input.company)
    const { id } = await trx
      .insertInto('plan_signal')
      .values({
        source_id: resolvedId,
        hubspot_company_id: input.company,
        note: input.note,
        url: input.url || null,
        created_by: account.id,
        ...(input.requested_on ? { requested_on: input.requested_on } : {}),
      })
      .returning('id')
      .executeTakeFirstOrThrow()
    await recordEvents(trx, [
      {
        source_id: resolvedId,
        kind: 'signal_added',
        actor: account.id,
        detail: { signal: id, company: { id: company.id, name: company.name } },
      },
    ])
    await refreshSources(trx, [resolvedId])
    return getSignal(trx, id)
  })
}

/** Correct a recorded signal's source, company, note, URL or request date, leaving the stub flags alone. */
export async function updateSignal(
  db: Kysely<Database>,
  id: number,
  changes: z.output<typeof SignalChangesBody>,
  account: Account,
): Promise<Signal> {
  return db.transaction().execute(async (trx) => {
    const signal = await trx
      .selectFrom('plan_signal')
      .select(['source_id', 'hubspot_company_id', 'note', 'url', 'requested_on'])
      .where('id', '=', id)
      .forUpdate()
      .executeTakeFirst()
    if (!signal) throw new NotFoundError('Signal not found')
    const values: Updateable<SignalTable> = { updated_by: account.id, updated_at: new Date() }
    if (changes.source !== undefined) {
      const sourceId = await resolveSourceId(trx, changes.source)
      if (sourceId === null) throw new NotFoundError('Source not found')
      values.source_id = sourceId
    }
    let company: Company | null = null
    if (changes.company !== undefined) {
      company = await ensureCompany(trx, changes.company)
      values.hubspot_company_id = changes.company
    }
    if (changes.note !== undefined) values.note = changes.note?.trim() || null
    if (changes.url !== undefined) values.url = changes.url || null
    if (changes.requested_on !== undefined) values.requested_on = changes.requested_on
    await trx.updateTable('plan_signal').set(values).where('id', '=', id).execute()
    if (values.source_id !== undefined && values.source_id !== signal.source_id) {
      company ??= await ensureCompany(trx, signal.hubspot_company_id)
      const refs = await sourceRefs(trx, [signal.source_id, values.source_id])
      const base = { signal: id, company: { id: company.id, name: company.name } }
      await recordEvents(trx, [
        {
          source_id: signal.source_id,
          kind: 'signal_moved_out',
          actor: account.id,
          detail: { ...base, to: refs.get(values.source_id) },
        },
        {
          source_id: values.source_id,
          kind: 'signal_moved_in',
          actor: account.id,
          detail: { ...base, from: refs.get(signal.source_id) },
        },
      ])
      await refreshSources(trx, [signal.source_id, values.source_id])
    }
    const edits: Record<string, { from: string | null; to: string | null }> = {}
    const compare = (field: string, from: string | null, to: string | null | undefined) => {
      if (to !== undefined && to !== from) edits[field] = { from, to }
    }
    compare('note', signal.note, values.note)
    compare('url', signal.url, values.url)
    compare('requested_on', signal.requested_on, values.requested_on)
    compare('company', signal.hubspot_company_id, values.hubspot_company_id)
    if (Object.keys(edits).length > 0) {
      company ??= await ensureCompany(trx, values.hubspot_company_id ?? signal.hubspot_company_id)
      await recordEvents(trx, [
        {
          source_id: values.source_id ?? signal.source_id,
          kind: 'signal_changed',
          actor: account.id,
          detail: { signal: id, company: { id: company.id, name: company.name }, changes: edits },
        },
      ])
    }
    return getSignal(trx, id)
  })
}

/** Delete a signal recorded by mistake. */
export async function deleteSignal(db: Kysely<Database>, id: number, account: Account): Promise<void> {
  await db.transaction().execute(async (trx) => {
    const signal = await trx
      .deleteFrom('plan_signal')
      .where('id', '=', id)
      .returning(['source_id', 'hubspot_company_id'])
      .executeTakeFirst()
    if (!signal) throw new NotFoundError('Signal not found')
    const company = await trx
      .selectFrom('plan_company')
      .select('name')
      .where('hubspot_id', '=', signal.hubspot_company_id)
      .executeTakeFirst()
    await recordEvents(trx, [
      {
        source_id: signal.source_id,
        kind: 'signal_removed',
        actor: account.id,
        detail: { signal: id, company: { id: signal.hubspot_company_id, name: company?.name ?? null } },
      },
    ])
    await refreshSources(trx, [signal.source_id])
  })
}

/** List every company with at least one signal, with its signals, using only cached company details. */
export async function listCustomers(db: Kysely<Database>): Promise<Customer[]> {
  const rows = await selectSignals(db)
    .orderBy('plan_company.name', (ob) => ob.asc().nullsLast())
    .orderBy('plan_signal.hubspot_company_id')
    .orderBy('plan_signal.requested_on', 'desc')
    .orderBy('plan_signal.id', 'desc')
    .execute()
  const customers = new Map<string, Customer>()
  for (const row of rows) {
    let customer = customers.get(row.hubspot_company_id)
    if (!customer) {
      customer = { id: row.hubspot_company_id, name: row.company_name, domain: row.company_domain, signals: [] }
      customers.set(row.hubspot_company_id, customer)
    }
    customer.signals.push({
      id: row.id,
      note: row.note,
      url: row.url,
      requested_on: row.requested_on,
      created_by: row.created_by,
      created_at: row.created_at,
      updated_by: row.updated_by,
      updated_at: row.updated_at,
      source: { id: row.source_id, name: row.source_name, status: row.source_status, stub: row.source_stub },
    })
  }
  return [...customers.values()]
}

/** Load a company from the cache with every signal recorded for it, newest request first. */
export async function getCustomer(db: Kysely<Database>, companyId: string): Promise<CustomerDetail> {
  if (!/^\d+$/.test(companyId)) throw new NotFoundError('Customer not found')
  const rows = await selectSignals(db)
    .where('plan_signal.hubspot_company_id', '=', companyId)
    .orderBy('plan_signal.requested_on', 'desc')
    .orderBy('plan_signal.id', 'desc')
    .execute()
  const cached = await db
    .selectFrom('plan_company')
    .select(['hubspot_id as id', 'name', 'domain'])
    .where('hubspot_id', '=', companyId)
    .executeTakeFirst()
  if (!cached && rows.length === 0) throw new NotFoundError('Customer not found')
  const company = cached ?? { id: companyId, name: null, domain: null }
  const ids = [...new Set(rows.map((r) => r.source_id))]
  const [datasets, issues] =
    ids.length === 0
      ? [[], []]
      : await Promise.all([
          linkedDatasets(db).select(['source_id', 'name']).where('source_id', 'in', ids).orderBy('name').execute(),
          db
            .selectFrom('plan_issue')
            .select(['source_id', 'number', 'state', 'labels'])
            .where('source_id', 'in', ids)
            .orderBy('number')
            .execute(),
        ])
  return {
    company,
    signals: rows.map((row) => ({
      id: row.id,
      note: row.note,
      url: row.url,
      requested_on: row.requested_on,
      source: { id: row.source_id, name: row.source_name, status: row.source_status },
      datasets: datasets
        .filter((d) => d.source_id === row.source_id)
        .map((d) => ({ name: d.name, url: `${DATASET_URL}${d.name}/` })),
      issues: issues
        .filter((i) => i.source_id === row.source_id)
        .map((i) => ({ number: i.number, state: i.state, labels: i.labels, url: `${ISSUE_URL}${i.number}` })),
    })),
  }
}
