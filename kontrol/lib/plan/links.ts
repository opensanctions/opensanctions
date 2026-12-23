import type { Kysely, Transaction } from 'kysely'
import { ISSUE_URL } from './constants.ts'
import type { Database, EventKind, Account } from '../core/db.ts'
import { NotFoundError } from '../core/errors.ts'
import { recordEvents, sourceRefs } from './events.ts'
import { getDataset } from '../datasets/read.ts'
import { resolveSourceId } from './merge.ts'
import type { IssueDetail, SourceSummary } from './schemas.ts'
import { getSourceSummary, summarizeSources } from './sources.ts'
import { refreshSources } from './sync.ts'

interface LinkKind {
  label: string
  linked: EventKind
  unlinked: EventKind
}

async function moveLink(
  db: Kysely<Database>,
  targetId: number,
  account: Account,
  kind: LinkKind,
  load: (trx: Transaction<Database>) => Promise<{ source_id: number | null; detail: object } | undefined>,
  update: (trx: Transaction<Database>, sourceId: number) => Promise<unknown>,
): Promise<number> {
  return db.transaction().execute(async (trx) => {
    const sourceId = await resolveSourceId(trx, targetId)
    if (sourceId === null) throw new NotFoundError('Source not found')
    const link = await load(trx)
    if (!link) throw new NotFoundError(`${kind.label} not found`)
    if (link.source_id === sourceId) return sourceId
    await update(trx, sourceId)
    await trx.updateTable('plan_source').set({ stub: false }).where('id', '=', sourceId).execute()
    const refs = await sourceRefs(trx, link.source_id === null ? [sourceId] : [link.source_id, sourceId])
    await recordEvents(trx, [
      {
        source_id: sourceId,
        kind: kind.linked,
        actor: account.id,
        detail: { ...link.detail, from: link.source_id === null ? null : refs.get(link.source_id) },
      },
      ...(link.source_id === null
        ? []
        : [{ source_id: link.source_id, kind: kind.unlinked, actor: account.id, detail: { ...link.detail, to: refs.get(sourceId) } }]),
    ])
    await refreshSources(trx, link.source_id === null ? [sourceId] : [link.source_id, sourceId])
    return sourceId
  })
}

/** Link a dataset to another source and return the source it now lives on. */
export async function setDatasetSource(
  db: Kysely<Database>,
  name: string,
  targetId: number,
  account: Account,
): Promise<SourceSummary> {
  const sourceId = await moveLink(
    db,
    targetId,
    account,
    { label: 'Dataset', linked: 'dataset_linked', unlinked: 'dataset_unlinked' },
    async (trx) => {
      const row = await trx
        .selectFrom('dataset')
        .leftJoin('plan_dataset_link', 'plan_dataset_link.dataset', 'dataset.name')
        .select(['plan_dataset_link.source_id', 'dataset.title'])
        .where('dataset.name', '=', name)
        .forUpdate('dataset')
        .executeTakeFirst()
      return row && { source_id: row.source_id, detail: { dataset: name, title: row.title } }
    },
    (trx, sourceId) =>
      trx
        .insertInto('plan_dataset_link')
        .values({ dataset: name, source_id: sourceId, linked_by: account.id, linked_at: new Date() })
        .onConflict((oc) =>
          oc.column('dataset').doUpdateSet((eb) => ({
            source_id: eb.ref('excluded.source_id'),
            linked_by: eb.ref('excluded.linked_by'),
            linked_at: eb.ref('excluded.linked_at'),
          })),
        )
        .execute(),
  )
  return getSourceSummary(db, sourceId)
}

/** Link an issue to another source and return the source it now lives on. */
export async function setIssueSource(
  db: Kysely<Database>,
  number: number,
  targetId: number,
  account: Account,
): Promise<SourceSummary> {
  const sourceId = await moveLink(
    db,
    targetId,
    account,
    { label: 'Issue', linked: 'issue_linked', unlinked: 'issue_unlinked' },
    async (trx) => {
      const row = await trx
        .selectFrom('plan_issue')
        .select(['source_id', 'title'])
        .where('number', '=', number)
        .forUpdate()
        .executeTakeFirst()
      return row && { source_id: row.source_id, detail: { number, title: row.title } }
    },
    (trx, sourceId) =>
      trx
        .updateTable('plan_issue')
        .set({ source_id: sourceId, linked_by: account.id, linked_at: new Date() })
        .where('number', '=', number)
        .execute(),
  )
  return getSourceSummary(db, sourceId)
}

/** Create an untracked source with no links. */
export async function createSource(db: Kysely<Database>, name: string, account: Account): Promise<SourceSummary> {
  const sourceId = await db.transaction().execute(async (trx) => {
    const { id } = await trx
      .insertInto('plan_source')
      .values({ name, created_by: account.id })
      .returning('id')
      .executeTakeFirstOrThrow()
    await recordEvents(trx, [{ source_id: id, kind: 'created', actor: account.id, detail: { name, stub: false } }])
    await refreshSources(trx, [id])
    return id
  })
  return getSourceSummary(db, sourceId)
}

/** Rename a source, following a merge. */
export async function renameSource(db: Kysely<Database>, id: number, name: string, account: Account): Promise<SourceSummary> {
  const sourceId = await db.transaction().execute(async (trx) => {
    const sourceId = await resolveSourceId(trx, id)
    if (sourceId === null) throw new NotFoundError('Source not found')
    const source = await trx
      .selectFrom('plan_source')
      .select('name')
      .where('id', '=', sourceId)
      .forUpdate()
      .executeTakeFirstOrThrow()
    if (source.name === name) return sourceId
    await trx.updateTable('plan_source').set({ name }).where('id', '=', sourceId).execute()
    await recordEvents(trx, [
      { source_id: sourceId, kind: 'renamed', actor: account.id, detail: { from: source.name, to: name } },
    ])
    await refreshSources(trx, [sourceId])
    return sourceId
  })
  return getSourceSummary(db, sourceId)
}

/** Add a name used for the source outside OpenSanctions data; adding it again changes nothing. */
export async function addSourceAlias(db: Kysely<Database>, id: number, alias: string, account: Account): Promise<SourceSummary> {
  const sourceId = await db.transaction().execute(async (trx) => {
    const sourceId = await resolveSourceId(trx, id)
    if (sourceId === null) throw new NotFoundError('Source not found')
    const added = await trx
      .insertInto('plan_alias')
      .values({ source_id: sourceId, alias, created_by: account.id })
      .onConflict((oc) => oc.columns(['source_id', 'alias']).doNothing())
      .returning('alias')
      .execute()
    await recordEvents(
      trx,
      added.map((a) => ({ source_id: sourceId, kind: 'alias_added', actor: account.id, detail: { alias: a.alias } })),
    )
    await refreshSources(trx, [sourceId])
    return sourceId
  })
  return getSourceSummary(db, sourceId)
}

/** Remove an alias added by mistake. */
export async function removeSourceAlias(db: Kysely<Database>, id: number, alias: string, account: Account): Promise<SourceSummary> {
  const sourceId = await db.transaction().execute(async (trx) => {
    const sourceId = await resolveSourceId(trx, id)
    if (sourceId === null) throw new NotFoundError('Source not found')
    const row = await trx
      .deleteFrom('plan_alias')
      .where('source_id', '=', sourceId)
      .where('alias', '=', alias)
      .returning('alias')
      .executeTakeFirst()
    if (!row) throw new NotFoundError('Alias not found on this source')
    await recordEvents(trx, [{ source_id: sourceId, kind: 'alias_removed', actor: account.id, detail: { alias: row.alias } }])
    await refreshSources(trx, [sourceId])
    return sourceId
  })
  return getSourceSummary(db, sourceId)
}

/** Load the source a dataset is linked to; a dataset the sync has not linked yet has none. */
export async function getDatasetSource(db: Kysely<Database>, name: string): Promise<SourceSummary> {
  const link = await db.selectFrom('plan_dataset_link').select('source_id').where('dataset', '=', name).executeTakeFirst()
  if (link) return getSourceSummary(db, link.source_id)
  await getDataset(db, name)
  throw new NotFoundError('Dataset has no source yet; the next sync links it')
}

/** Load a planning issue with the source it is linked to. */
export async function getIssue(db: Kysely<Database>, number: number): Promise<IssueDetail> {
  const issue = await db
    .selectFrom('plan_issue')
    .leftJoin('plan_source', 'plan_source.id', 'plan_issue.source_id')
    .select([
      'plan_issue.number',
      'plan_issue.title',
      'plan_issue.state',
      'plan_issue.labels',
      'plan_source.id as source_id',
      'plan_source.name as source_name',
      'plan_source.status as source_status',
      'plan_source.stub as source_stub',
    ])
    .where('plan_issue.number', '=', number)
    .executeTakeFirst()
  if (!issue) throw new NotFoundError('Issue not found')
  const { source_id, source_name, source_status, source_stub, ...fields } = issue
  const [source] =
    source_id === null
      ? [null]
      : await summarizeSources(db, [{ id: source_id, name: source_name!, status: source_status!, stub: source_stub! }])
  return { ...fields, url: `${ISSUE_URL}${fields.number}`, source }
}
