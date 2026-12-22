import type { Kysely, Transaction } from 'kysely'
import { ISSUE_URL } from './constants.ts'
import type { Database, EventKind, User } from './db.ts'
import { NotFoundError } from './errors.ts'
import { recordEvents, sourceRefs } from './events.ts'
import { resolveSourceId } from './merge.ts'
import type { DatasetDetail, IssueDetail, SourceSummary } from './schemas.ts'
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
  user: User,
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
    await trx.updateTable('sources').set({ stub: false }).where('id', '=', sourceId).execute()
    const refs = await sourceRefs(trx, link.source_id === null ? [sourceId] : [link.source_id, sourceId])
    await recordEvents(trx, [
      {
        source_id: sourceId,
        kind: kind.linked,
        actor: user.id,
        detail: { ...link.detail, from: link.source_id === null ? null : refs.get(link.source_id) },
      },
      ...(link.source_id === null
        ? []
        : [{ source_id: link.source_id, kind: kind.unlinked, actor: user.id, detail: { ...link.detail, to: refs.get(sourceId) } }]),
    ])
    await refreshSources(trx, link.source_id === null ? [sourceId] : [link.source_id, sourceId])
    return sourceId
  })
}

/** Link a dataset to another source and return the source it now lives on. */
export async function moveDataset(
  db: Kysely<Database>,
  name: string,
  targetId: number,
  user: User,
): Promise<SourceSummary> {
  const sourceId = await moveLink(
    db,
    targetId,
    user,
    { label: 'Dataset', linked: 'dataset_linked', unlinked: 'dataset_unlinked' },
    async (trx) => {
      const row = await trx
        .selectFrom('datasets')
        .select(['source_id', 'title'])
        .where('name', '=', name)
        .forUpdate()
        .executeTakeFirst()
      return row && { source_id: row.source_id, detail: { dataset: name, title: row.title } }
    },
    (trx, sourceId) =>
      trx
        .updateTable('datasets')
        .set({ source_id: sourceId, linked_by: user.id, linked_at: new Date() })
        .where('name', '=', name)
        .execute(),
  )
  return getSourceSummary(db, sourceId)
}

/** Link an issue to another source and return the source it now lives on. */
export async function moveIssue(
  db: Kysely<Database>,
  number: number,
  targetId: number,
  user: User,
): Promise<SourceSummary> {
  const sourceId = await moveLink(
    db,
    targetId,
    user,
    { label: 'Issue', linked: 'issue_linked', unlinked: 'issue_unlinked' },
    async (trx) => {
      const row = await trx
        .selectFrom('issues')
        .select(['source_id', 'title'])
        .where('number', '=', number)
        .forUpdate()
        .executeTakeFirst()
      return row && { source_id: row.source_id, detail: { number, title: row.title } }
    },
    (trx, sourceId) =>
      trx
        .updateTable('issues')
        .set({ source_id: sourceId, linked_by: user.id, linked_at: new Date() })
        .where('number', '=', number)
        .execute(),
  )
  return getSourceSummary(db, sourceId)
}

/** Create an untracked source with no links. */
export async function createSource(db: Kysely<Database>, name: string, user: User): Promise<SourceSummary> {
  const sourceId = await db.transaction().execute(async (trx) => {
    const { id } = await trx
      .insertInto('sources')
      .values({ name, created_by: user.id })
      .returning('id')
      .executeTakeFirstOrThrow()
    await recordEvents(trx, [{ source_id: id, kind: 'created', actor: user.id, detail: { name, stub: false } }])
    await refreshSources(trx, [id])
    return id
  })
  return getSourceSummary(db, sourceId)
}

/** Rename a source, following a merge. */
export async function renameSource(db: Kysely<Database>, id: number, name: string, user: User): Promise<SourceSummary> {
  const sourceId = await db.transaction().execute(async (trx) => {
    const sourceId = await resolveSourceId(trx, id)
    if (sourceId === null) throw new NotFoundError('Source not found')
    const source = await trx
      .selectFrom('sources')
      .select('name')
      .where('id', '=', sourceId)
      .forUpdate()
      .executeTakeFirstOrThrow()
    if (source.name === name) return sourceId
    await trx.updateTable('sources').set({ name }).where('id', '=', sourceId).execute()
    await recordEvents(trx, [
      { source_id: sourceId, kind: 'renamed', actor: user.id, detail: { from: source.name, to: name } },
    ])
    await refreshSources(trx, [sourceId])
    return sourceId
  })
  return getSourceSummary(db, sourceId)
}

/** Add a name used for the source outside OpenSanctions data; adding it again changes nothing. */
export async function addAlias(db: Kysely<Database>, id: number, alias: string, user: User): Promise<SourceSummary> {
  const sourceId = await db.transaction().execute(async (trx) => {
    const sourceId = await resolveSourceId(trx, id)
    if (sourceId === null) throw new NotFoundError('Source not found')
    const added = await trx
      .insertInto('aliases')
      .values({ source_id: sourceId, alias, created_by: user.id })
      .onConflict((oc) => oc.columns(['source_id', 'alias']).doNothing())
      .returning('alias')
      .execute()
    await recordEvents(
      trx,
      added.map((a) => ({ source_id: sourceId, kind: 'alias_added', actor: user.id, detail: { alias: a.alias } })),
    )
    await refreshSources(trx, [sourceId])
    return sourceId
  })
  return getSourceSummary(db, sourceId)
}

/** Remove an alias added by mistake. */
export async function removeAlias(db: Kysely<Database>, id: number, alias: string, user: User): Promise<SourceSummary> {
  const sourceId = await db.transaction().execute(async (trx) => {
    const sourceId = await resolveSourceId(trx, id)
    if (sourceId === null) throw new NotFoundError('Source not found')
    const row = await trx
      .deleteFrom('aliases')
      .where('source_id', '=', sourceId)
      .where('alias', '=', alias)
      .returning('alias')
      .executeTakeFirst()
    if (!row) throw new NotFoundError('Alias not found on this source')
    await recordEvents(trx, [{ source_id: sourceId, kind: 'alias_removed', actor: user.id, detail: { alias: row.alias } }])
    await refreshSources(trx, [sourceId])
    return sourceId
  })
  return getSourceSummary(db, sourceId)
}

/** Load a catalog dataset with the source it is linked to. */
export async function getDataset(db: Kysely<Database>, name: string): Promise<DatasetDetail> {
  const dataset = await db
    .selectFrom('datasets')
    .leftJoin('sources', 'sources.id', 'datasets.source_id')
    .select([
      'datasets.name',
      'datasets.title',
      'datasets.publisher_name',
      'datasets.publisher_country',
      'datasets.url',
      'datasets.deprecated',
      'datasets.published_on',
      'sources.id as source_id',
      'sources.name as source_name',
      'sources.status as source_status',
      'sources.stub as source_stub',
    ])
    .where('datasets.name', '=', name)
    .executeTakeFirst()
  if (!dataset) throw new NotFoundError('Dataset not found')
  const { source_id, source_name, source_status, source_stub, ...fields } = dataset
  const [source] =
    source_id === null
      ? [null]
      : await summarizeSources(db, [{ id: source_id, name: source_name!, status: source_status!, stub: source_stub! }])
  return { ...fields, source }
}

/** Load a planning issue with the source it is linked to. */
export async function getIssue(db: Kysely<Database>, number: number): Promise<IssueDetail> {
  const issue = await db
    .selectFrom('issues')
    .leftJoin('sources', 'sources.id', 'issues.source_id')
    .select([
      'issues.number',
      'issues.title',
      'issues.state',
      'issues.labels',
      'sources.id as source_id',
      'sources.name as source_name',
      'sources.status as source_status',
      'sources.stub as source_stub',
    ])
    .where('issues.number', '=', number)
    .executeTakeFirst()
  if (!issue) throw new NotFoundError('Issue not found')
  const { source_id, source_name, source_status, source_stub, ...fields } = issue
  const [source] =
    source_id === null
      ? [null]
      : await summarizeSources(db, [{ id: source_id, name: source_name!, status: source_status!, stub: source_stub! }])
  return { ...fields, url: `${ISSUE_URL}${fields.number}`, source }
}
