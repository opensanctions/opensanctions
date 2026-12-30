import Link from 'next/link'
import { redirect } from 'next/navigation'
import { BoxArrowUpRight } from 'react-bootstrap-icons'

import FilterBar from '@/components/FilterBar'
import FilterMenu from '@/components/FilterMenu'
import FilterPill from '@/components/FilterPill'
import NoAccess from '@/components/NoAccess'
import Notice from '@/components/Notice'
import ClusterTable from '@/components/resolver/ClusterTable'
import CopyId from '@/components/resolver/CopyId'
import EntityTabs from '@/components/resolver/EntityTabs'
import HistoryTable from '@/components/resolver/HistoryTable'
import NotTheSameTables from '@/components/resolver/NotTheSameTables'
import { entityHref } from '@/components/resolver/parts'
import Toolbar from '@/components/Toolbar'
import { pageAccess } from '@/lib/core/auth'
import { NotFoundError, UnavailableError } from '@/lib/core/errors'
import { formatCount } from '@/lib/core/format'
import { parse } from '@/lib/core/schemas'
import { viewHref } from '@/lib/core/view'
import { zavodForPage } from '@/lib/core/zavod'
import { clusterLines, entitySummary, filterLines, history, memberNote, notTheSame } from '@/lib/resolver/display'
import { listEntityStatements, getEntity } from '@/lib/resolver/read'
import { EntityView } from '@/lib/resolver/schemas'
import type { Statement } from '@/lib/resolver/schemas'
import styles from '@/styles/resolver/Resolver.module.scss'

export const dynamic = 'force-dynamic'

const RESOLVER_CRUMB = { href: '/resolver', label: 'Resolver' }
// An entity of up to this many source records opens with every record's statements shown.
const OPEN_UP_TO = 10
const JUDGEMENTS = [
  { value: 'positive', className: 'text-success' },
  { value: 'negative', className: 'text-danger' },
  { value: 'unsure', className: 'text-warning' },
] as const

const plural = (n: number, word: string) => `${formatCount(n)} ${word}${n === 1 ? '' : 's'}`

/** Count the values of one field, for a filter menu: the commonest first. */
function tally(values: (string | null)[]): [string, number][] {
  const counts = new Map<string, number>()
  for (const value of values) if (value !== null) counts.set(value, (counts.get(value) ?? 0) + 1)
  return [...counts].sort((a, b) => b[1] - a[1] || (a[0] < b[0] ? -1 : 1))
}

export default async function ResolverEntityPage({ params, searchParams }: PageProps<'/resolver/[id]'>) {
  const access = await pageAccess('resolver')
  if (!access) return <NoAccess resource="resolver" />
  const id = decodeURIComponent((await params).id)
  const zavod = await zavodForPage('resolver', 'statement')
  if (zavod instanceof UnavailableError) {
    return (
      <>
        <Toolbar title={id} parents={[RESOLVER_CRUMB]} />
        <Notice>The resolver cannot be shown: {zavod.message}.</Notice>
      </>
    )
  }

  const view = parse(EntityView, await searchParams)
  const entity = await getEntity(zavod, id).catch((error: unknown) => {
    if (error instanceof NotFoundError) return null
    throw error
  })
  if (entity === null) redirect(viewHref('/resolver', { id }))
  const path = entityHref(entity.canonical_id)
  if (entity.canonical_id !== id) redirect(`${viewHref(path, { from: id })}#${encodeURIComponent(id)}`)

  const { tab, from, ...filters } = view
  const go = (next: Partial<EntityView>) =>
    viewHref(path, { tab: tab === 'cluster' ? undefined : tab, from, ...filters, ...next })
  const summary = entitySummary(entity)
  const apart = notTheSame(entity)
  const changes = history(entity)
  const statements: Statement[] = tab === 'cluster' ? await listEntityStatements(zavod, id, {}) : []
  const users = tab === 'not' ? apart.flatMap((group) => group.rows) : changes
  const came = from !== undefined && from !== id && entity.members.some((member) => member.id === from)

  const userFilter = (
    <>
      {view.user ? (
        <FilterPill name="User" removeHref={go({ user: undefined })}>
          {view.user}
        </FilterPill>
      ) : (
        <FilterMenu
          label="User"
          options={tally(users.map((row) => row.decision.user)).map(([user, count]) => ({
            label: user,
            count,
            href: go({ user }),
          }))}
        />
      )}
    </>
  )

  return (
    <div className={styles.view}>
      <Toolbar title={id} parents={[RESOLVER_CRUMB]} meta={
          <span className="d-inline-flex align-items-center gap-2">
            <CopyId id={id} />
            {summary.kind}
          </span>
        }
      >
        <a
          href={`https://www.opensanctions.org/entities/${encodeURIComponent(id)}/`}
          className="btn btn-outline-secondary"
          target="_blank"
          rel="noopener noreferrer"
        >
          Open on opensanctions.org <BoxArrowUpRight aria-hidden="true" />
        </a>
      </Toolbar>
      <div className={styles.facts}>
        {summary.schemata.length > 0 && (
          <span className={`font-monospace ${summary.schemata.length > 1 ? 'text-warning fw-semibold' : ''}`}>
            {summary.schemata.join(', ')}
          </span>
        )}
        <span className="text-body-secondary">
          {plural(summary.records, 'source record')} · {plural(summary.datasets.length, 'dataset')} ·{' '}
          {plural(summary.statements, 'statement')}
        </span>
      </div>
      {came && (
        <div className={styles.notice}>
          <span>
            <span className="font-monospace">{from}</span> is part of this entity.
          </span>
          <Link href={go({ from: undefined })} className="ms-auto">
            Dismiss
          </Link>
        </div>
      )}
      <EntityTabs
        selected={tab}
        counts={{ cluster: summary.records, not: apart.reduce((sum, group) => sum + group.rows.length, 0), history: changes.length }}
        hrefFor={(next) => viewHref(path, { tab: next === 'cluster' ? undefined : next, from })}
      />
      {tab === 'cluster' && (
        <ClusterTable
          rows={filterLines(clusterLines(entity), statements, view).map((line) => {
            const member = entity.members.find((m) => m.id === line.id)!
            return { ...line, member, ...memberNote(member, entity) }
          })}
          open={summary.records <= OPEN_UP_TO || Boolean(view.dataset || view.prop)}
        >
          {view.dataset ? (
            <FilterPill name="Dataset" removeHref={go({ dataset: undefined })}>
              {view.dataset}
            </FilterPill>
          ) : (
            <FilterMenu
              label="Dataset"
              options={tally(statements.filter((s) => !view.prop || s.prop === view.prop).map((s) => s.dataset)).map(
                ([dataset, count]) => ({ label: dataset, count, href: go({ dataset }) }),
              )}
            />
          )}
          {view.prop ? (
            <FilterPill name="Property" removeHref={go({ prop: undefined })}>
              {view.prop}
            </FilterPill>
          ) : (
            <FilterMenu
              label="Property"
              options={tally(statements.filter((s) => !view.dataset || s.dataset === view.dataset).map((s) => s.prop)).map(
                ([prop, count]) => ({ label: prop, count, href: go({ prop }) }),
              )}
            />
          )}
        </ClusterTable>
      )}
      {tab === 'not' && (
        <>
          <FilterBar>{userFilter}</FilterBar>
          <div className={styles.rest}>
            <NotTheSameTables entity={entity} groups={notTheSame(entity, view)} />
          </div>
        </>
      )}
      {tab === 'history' && (
        <>
          <FilterBar>
            {view.judgement ? (
              <FilterPill name="Judgement" removeHref={go({ judgement: undefined })}>
                {view.judgement}
              </FilterPill>
            ) : (
              <FilterMenu
                label="Judgement"
                options={JUDGEMENTS.map(({ value, className }) => ({ label: value, className, href: go({ judgement: value }) }))}
              />
            )}
            {view.state ? (
              <FilterPill name="State" removeHref={go({ state: undefined })}>
                {view.state}
              </FilterPill>
            ) : (
              <FilterMenu
                label="State"
                options={[
                  { label: 'live', href: go({ state: 'live' }) },
                  { label: 'deleted', className: 'text-danger', href: go({ state: 'deleted' }) },
                ]}
              />
            )}
            {userFilter}
          </FilterBar>
          <div className={styles.rest}>
            <HistoryTable canonicalId={id} rows={history(entity, view)} />
          </div>
        </>
      )}
    </div>
  )
}
