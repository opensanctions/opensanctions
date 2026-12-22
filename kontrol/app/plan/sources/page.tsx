import Link from 'next/link'
import Table from 'react-bootstrap/Table'

import FilterBar from '@/components/FilterBar'
import Icon from '@/components/Icon'
import IssueLabel from '@/components/IssueLabel'
import SideNav from '@/components/SideNav'
import Toolbar from '@/components/Toolbar'
import { NEW_ISSUE_HINT, NEW_ISSUE_URL } from '@/lib/plan/constants'
import { getDb } from '@/lib/core/db'
import type { SourceStatus } from '@/lib/core/db'
import { formatCount, formatTime } from '@/lib/core/format'
import { labelColors } from '@/lib/plan/github'
import { SourceListQuery } from '@/lib/plan/schemas'
import { parse } from '@/lib/core/schemas'
import { listSources, sourceFacets } from '@/lib/plan/sources'
import { DEFAULT_SORT, SOURCES_PAGE_SIZE, nextSort, sourcesHref } from '@/lib/plan/sourcesHref'
import type { SortKey } from '@/lib/plan/sourcesHref'
import { territoryNames } from '@/lib/core/territories'
import styles from '@/styles/Sources.module.scss'

const STATUSES: SourceStatus[] = ['live', 'pending', 'closed', 'untracked', 'deprecated']

function SortHeader({ view, column, label, className }: { view: SourceListQuery; column: SortKey; label: string; className?: string }) {
  const sort = view.sort ?? (view.q ? undefined : DEFAULT_SORT)
  const active = sort === column || sort === `-${column}`
  const ascending = sort === column
  return (
    <th className={className} aria-sort={active ? (ascending ? 'ascending' : 'descending') : 'none'}>
      <Link className={styles.sortLink} href={sourcesHref({ ...view, sort: nextSort(sort, column), offset: 0 })}>
        {label}
        {active ? (
          <Icon name="chevron-down" className={ascending ? `${styles.sortIcon} ${styles.ascending}` : styles.sortIcon} />
        ) : (
          <Icon name="chevron-expand" className={`${styles.sortIcon} ${styles.idle}`} />
        )}
      </Link>
    </th>
  )
}

export default async function SourcesPage({ searchParams }: PageProps<'/plan/sources'>) {
  const view = parse(SourceListQuery, { limit: String(SOURCES_PAGE_SIZE), ...(await searchParams) })
  const db = getDb()
  const [list, facets, names, colors] = await Promise.all([
    listSources(db, view),
    sourceFacets(db),
    territoryNames(),
    labelColors(),
  ])
  const { labels, territories, synced_at: synced } = facets
  const counts = new Map(facets.statuses.map((s) => [s.status, s.count]))
  const { status, limit, offset } = view
  const all = [...counts.values()].reduce((a, b) => a + b, 0)
  const last = Math.min(offset + limit, list.total)

  return (
    <div className={styles.layout}>
      <SideNav
        title="Status"
        items={[
          { href: sourcesHref({ ...view, status: [], offset: 0 }), label: 'All sources', count: formatCount(all), current: status.length === 0 },
          ...STATUSES.map((s) => ({
            href: sourcesHref({ ...view, status: [s], offset: 0 }),
            label: s.charAt(0).toUpperCase() + s.slice(1),
            count: formatCount(counts.get(s) ?? 0),
            current: status.length === 1 && status[0] === s,
          })),
        ]}
      />
      <div className={styles.content}>
        <Toolbar
          title="Sources"
          meta={`${formatCount(list.total)} sources${synced ? ` · synced ${formatTime(synced)} UTC` : ''}`}
        >
          <a
            className="btn btn-outline-secondary"
            href={NEW_ISSUE_URL}
            target="_blank"
            rel="noopener"
            title={NEW_ISSUE_HINT}
          >
            New source
            <Icon name="external" />
          </a>
        </Toolbar>
        <FilterBar
          view={view}
          statuses={STATUSES.map((s) => ({ name: s, count: counts.get(s) ?? 0 })).sort((a, b) => b.count - a.count)}
          labels={labels.map((l) => ({ ...l, color: colors.get(l.name) }))}
          territories={territories.map((t) => ({ ...t, name: names.get(t.code) ?? t.code }))}
        />
        <div className={styles.body}>
          <div className={styles.frame}>
            <Table hover className="mb-0">
              <thead>
                <tr>
                  <SortHeader view={view} column="name" label="Source" />
                  <th>Status</th>
                  <SortHeader view={view} column="signals" label="Signals" className="text-end" />
                  <SortHeader view={view} column="published" label="Published" />
                  <th>Issues</th>
                  <th>Labels</th>
                  <th className="text-end">Datasets</th>
                  <th>Territories</th>
                  <SortHeader view={view} column="updated" label="Updated" />
                </tr>
              </thead>
              <tbody>
                {list.rows.map((row) => (
                  <tr key={row.id}>
                    <td className={styles.name}>
                      <Link href={`/plan/sources/${row.id}`}>{row.name}</Link>
                    </td>
                    <td>
                      {view.status.includes(row.status) ? (
                        <span className={`status-${row.status}`}>{row.status}</span>
                      ) : (
                        <Link
                          className={`status-${row.status}`}
                          href={sourcesHref({ ...view, status: [...view.status, row.status], offset: 0 })}
                          title={`Filter by ${row.status}`}
                        >
                          {row.status}
                        </Link>
                      )}
                    </td>
                    <td className="text-end">{row.signals || ''}</td>
                    <td className="font-monospace">{row.published}</td>
                    <td className="font-monospace">
                      {row.issues.map((issue, i) => (
                        <span key={issue.number}>
                          {i > 0 && ' · '}
                          <a href={issue.url}>#{issue.number}</a>{' '}
                          <span className="text-body-secondary">{issue.state}</span>
                        </span>
                      ))}
                    </td>
                    <td className={styles.labels}>
                      {[...new Set(row.issues.flatMap((i) => i.labels))].map((l) =>
                        view.label.includes(l) ? (
                          <IssueLabel key={l} name={l} color={colors.get(l)} />
                        ) : (
                          <Link
                            key={l}
                            className={styles.labelLink}
                            href={sourcesHref({ ...view, label: [...view.label, l], offset: 0 })}
                            title={`Filter by ${l}`}
                          >
                            <IssueLabel name={l} color={colors.get(l)} />
                          </Link>
                        ),
                      )}
                    </td>
                    <td className="text-end">{row.datasets.length || ''}</td>
                    <td className="font-monospace" title={row.territories.map((c) => names.get(c) ?? c).join(', ')}>
                      {row.territories.join(' ')}
                    </td>
                    <td className="font-monospace text-body-secondary">{formatTime(row.updated)}</td>
                  </tr>
                ))}
              </tbody>
            </Table>
            {list.total === 0 && (
              <div className={styles.empty}>
                <strong>No sources match these filters.</strong>
                <span>Remove a filter to see more.</span>
              </div>
            )}
            <div className={styles.foot}>
              <span>{list.total > 0 ? `${offset + 1}–${last} of ${formatCount(list.total)}` : '0 of 0'}</span>
              <div className="btn-group">
                {offset > 0 ? (
                  <Link className="btn btn-outline-secondary btn-sm" href={sourcesHref({ ...view, offset: Math.max(0, offset - limit) })}>
                    Previous
                  </Link>
                ) : (
                  <span className="btn btn-outline-secondary btn-sm disabled">Previous</span>
                )}
                {last < list.total ? (
                  <Link className="btn btn-outline-secondary btn-sm" href={sourcesHref({ ...view, offset: offset + limit })}>
                    Next
                  </Link>
                ) : (
                  <span className="btn btn-outline-secondary btn-sm disabled">Next</span>
                )}
              </div>
            </div>
          </div>
        </div>
      </div>
    </div>
  )
}
