import Link from 'next/link'
import { BoxArrowUpRight } from 'react-bootstrap-icons'

import DataTable from '@/components/DataTable'
import EmptyState from '@/components/EmptyState'
import FilterBar from '@/components/FilterBar'
import FilterMenu from '@/components/FilterMenu'
import FilterPill from '@/components/FilterPill'
import Frame from '@/components/Frame'
import Hint from '@/components/Hint'
import ListSearch from '@/components/ListSearch'
import Pager from '@/components/Pager'
import IssueLabel from '@/components/plan/IssueLabel'
import SourceStatus, { STATUS_TEXT } from '@/components/plan/SourceStatus'
import SyncButton from '@/components/plan/SyncButton'
import SideNav from '@/components/SideNav'
import SortHeader from '@/components/SortHeader'
import TerritoryFilterMenu from '@/components/TerritoryFilterMenu'
import Stamp from '@/components/Stamp'
import NoAccess from '@/components/NoAccess'
import Toolbar from '@/components/Toolbar'
import { pageAccess } from '@/lib/core/auth'
import { getDb } from '@/lib/core/db'
import { formatCount, formatTime } from '@/lib/core/format'
import { parse } from '@/lib/core/schemas'
import { territoryNames } from '@/lib/core/territories'
import { NEW_ISSUE_HINT, NEW_ISSUE_URL, PLAN_CRUMB } from '@/lib/plan/constants'
import { labelColors } from '@/lib/plan/github'
import { SourceListQuery } from '@/lib/plan/schemas'
import type { SourceStatus as Status } from '@/lib/plan/schemas'
import { listSources, sourceFacets } from '@/lib/plan/sources'
import { DEFAULT_SORT, SOURCES_PAGE_SIZE, nextSort, sourcesHref } from '@/lib/plan/sourcesHref'
import type { SortKey } from '@/lib/plan/sourcesHref'
import styles from '@/styles/plan/Sources.module.scss'

const STATUSES: Status[] = ['live', 'pending', 'closed', 'untracked', 'deprecated']

export default async function SourcesPage({ searchParams }: PageProps<'/plan/sources'>) {
  const access = await pageAccess('plan:read', 'plan:write')
  if (!access) return <NoAccess area="planning" role="viewer" />
  const view = parse(SourceListQuery, {
    limit: String(SOURCES_PAGE_SIZE),
    ...(await searchParams),
  })
  const db = getDb()
  const [list, facets, names, colors] = await Promise.all([
    listSources(db, view),
    sourceFacets(db),
    territoryNames(),
    labelColors(),
  ])
  const { labels, territories, synced_at: synced } = facets
  const counts = new Map(facets.statuses.map((s) => [s.status, s.count]))
  const { status, label, territory } = view
  const all = [...counts.values()].reduce((a, b) => a + b, 0)
  const go = (next: Partial<SourceListQuery>) => sourcesHref({ ...view, ...next, offset: 0 })
  const sort = view.sort ?? (view.q ? undefined : DEFAULT_SORT)
  const sortHeader = (column: SortKey) => ({
    href: go({ sort: nextSort(sort, column) }),
    direction: sort === column ? ('asc' as const) : sort === `-${column}` ? ('desc' as const) : undefined,
  })

  return (
    <div className={styles.layout}>
      <SideNav
        title="Status"
        items={[
          {
            href: go({ status: [] }),
            label: 'All sources',
            count: formatCount(all),
            current: status.length === 0,
          },
          ...STATUSES.map((s) => ({
            href: go({ status: [s] }),
            label: s.charAt(0).toUpperCase() + s.slice(1),
            count: formatCount(counts.get(s) ?? 0),
            current: status.length === 1 && status[0] === s,
          })),
        ]}
      />
      <div className={styles.content}>
        <Toolbar title="Sources" parents={[PLAN_CRUMB]} meta={formatCount(list.total)}>
          <SyncButton lastSync={synced && formatTime(synced)} locked={access.locked} />
          <Hint text={NEW_ISSUE_HINT}>
            <a className="btn btn-outline-secondary" href={NEW_ISSUE_URL} target="_blank" rel="noopener">
              New source <BoxArrowUpRight aria-hidden="true" />
            </a>
          </Hint>
        </Toolbar>
        <FilterBar>
          <ListSearch
            label="Search names, aliases, hostnames"
            placeholder="Search names, aliases, hostnames"
            path="/plan/sources"
            q={view.q}
            params={{
              status,
              label,
              territory,
              sort: view.sort,
              stub: view.stub,
            }}
          />
          <FilterMenu
            label="Status"
            options={STATUSES.filter((s) => !status.includes(s))
              .map((s) => ({
                label: s,
                className: `fw-semibold ${STATUS_TEXT[s]}`,
                count: counts.get(s) ?? 0,
                href: go({ status: [...status, s] }),
              }))
              .sort((a, b) => b.count - a.count)}
          />
          <FilterMenu
            label="Label"
            options={labels
              .filter((l) => !label.includes(l.name))
              .map((l) => ({
                label: l.name,
                count: l.count,
                href: go({ label: [...label, l.name] }),
              }))}
          />
          <TerritoryFilterMenu
            options={territories
              .filter((t) => !territory.includes(t.code))
              .map((t) => ({
                code: t.code,
                name: names.get(t.code) ?? t.code,
                count: t.count,
                href: go({ territory: [...territory, t.code] }),
              }))}
          />
          {status.map((s) => (
            <FilterPill key={s} name="Status" removeHref={go({ status: status.filter((x) => x !== s) })}>
              {s}
            </FilterPill>
          ))}
          {label.map((l) => (
            <FilterPill key={l} name="Label" removeHref={go({ label: label.filter((x) => x !== l) })}>
              {l}
            </FilterPill>
          ))}
          {territory.map((code) => (
            <FilterPill
              key={code}
              name="Territory"
              removeHref={go({
                territory: territory.filter((x) => x !== code),
              })}
            >
              {code} {names.get(code)}
            </FilterPill>
          ))}
          {status.length + label.length + territory.length > 0 && (
            <Link className="btn btn-link btn-sm" href={go({ status: [], label: [], territory: [] })}>
              Clear filters
            </Link>
          )}
        </FilterBar>
        <div className="p-4">
          <Frame>
            <DataTable>
              <thead>
                <tr>
                  <SortHeader {...sortHeader('name')}>Source</SortHeader>
                  <th>Status</th>
                  <SortHeader {...sortHeader('signals')} className="text-end">
                    Signals
                  </SortHeader>
                  <SortHeader {...sortHeader('published')}>Published</SortHeader>
                  <th>Issues</th>
                  <th>Labels</th>
                  <th className="text-end">Datasets</th>
                  <th>Territories</th>
                  <SortHeader {...sortHeader('updated')}>Updated</SortHeader>
                </tr>
              </thead>
              <tbody>
                {list.rows.map((row) => (
                  <tr key={row.id}>
                    <td className={styles.name}>
                      <Link href={`/plan/sources/${row.id}`}>{row.name}</Link>
                    </td>
                    <td>
                      {status.includes(row.status) ? (
                        <SourceStatus status={row.status} />
                      ) : (
                        <Hint text={`Filter by ${row.status}`}>
                          <Link className="text-decoration-none" href={go({ status: [...status, row.status] })}>
                            <SourceStatus status={row.status} />
                          </Link>
                        </Hint>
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
                    <td>
                      <span className="d-inline-flex gap-1">
                        {[...new Set(row.issues.flatMap((i) => i.labels))].map((l) =>
                          label.includes(l) ? (
                            <IssueLabel key={l} name={l} color={colors.get(l)} />
                          ) : (
                            <Link key={l} className="text-decoration-none" href={go({ label: [...label, l] })}>
                              <IssueLabel name={l} color={colors.get(l)} />
                            </Link>
                          ),
                        )}
                      </span>
                    </td>
                    <td className="text-end">{row.datasets.length || ''}</td>
                    <td>
                      {row.territories.length > 0 && (
                        <Hint text={row.territories.map((c) => names.get(c) ?? c).join(', ')}>
                          <span className="font-monospace">{row.territories.join(' ')}</span>
                        </Hint>
                      )}
                    </td>
                    <td>{row.updated && <Stamp at={row.updated} />}</td>
                  </tr>
                ))}
              </tbody>
            </DataTable>
            {list.total === 0 && (
              <EmptyState title="No sources match these filters.">Remove a filter to see more.</EmptyState>
            )}
            <Pager
              offset={view.offset}
              limit={view.limit}
              total={list.total}
              hrefFor={(offset) => sourcesHref({ ...view, offset })}
            />
          </Frame>
        </div>
      </div>
    </div>
  )
}
