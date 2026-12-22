import Link from 'next/link'
import { notFound } from 'next/navigation'
import { Fragment } from 'react'
import { BoxArrowUpRight } from 'react-bootstrap-icons'

import DataTable, { actionsCell } from '@/components/DataTable'
import EmptyState from '@/components/EmptyState'
import FilterMenu from '@/components/FilterMenu'
import FilterPill from '@/components/FilterPill'
import Frame from '@/components/Frame'
import Hint from '@/components/Hint'
import AddSignalForm from '@/components/plan/AddSignalForm'
import DeleteSignalButton from '@/components/plan/DeleteSignalButton'
import SignalNote from '@/components/plan/SignalNote'
import SourceStatus, { STATUS_ROW, STATUS_TEXT } from '@/components/plan/SourceStatus'
import NoAccess from '@/components/NoAccess'
import Toolbar from '@/components/Toolbar'
import { pageAccess } from '@/lib/core/auth'
import { getDb } from '@/lib/core/db'
import { viewHref } from '@/lib/core/view'
import { PLAN_CRUMB, hubspotCompanyUrl } from '@/lib/plan/constants'
import { CustomerViewParams } from '@/lib/plan/schemas'
import type { SourceStatus as Status } from '@/lib/plan/schemas'
import { getCustomer } from '@/lib/plan/signals'
import styles from '@/styles/plan/Customers.module.scss'

const STATUSES: Status[] = ['live', 'pending', 'closed', 'untracked', 'deprecated']

export default async function CustomerPage({ params, searchParams }: PageProps<'/plan/customers/[id]'>) {
  const access = await pageAccess('plan:read', 'plan:write')
  if (!access) return <NoAccess area="planning" role="viewer" />
  const id = (await params).id
  if (!/^\d+$/.test(id)) notFound()
  const { status } = CustomerViewParams.parse(await searchParams)
  const customer = await getCustomer(getDb(), id)
  if (!customer) notFound()
  const { company } = customer
  const hubspotUrl = hubspotCompanyUrl(company.id)
  const go = (statuses: Status[]) => viewHref(`/plan/customers/${id}`, { status: statuses })
  const sources = new Map(customer.signals.map((s) => [s.source.id, s.source.status]))
  const counts = STATUSES.map((s) => ({
    status: s,
    count: [...sources.values()].filter((v) => v === s).length,
  }))
  const signals = status.length ? customer.signals.filter((s) => status.includes(s.source.status)) : customer.signals

  return (
    <div className={styles.page}>
      <Toolbar
        title={company.name ?? company.id}
        parents={[PLAN_CRUMB, { href: '/plan/customers', label: 'Customers' }]}
        meta={`hubspot ${company.id}`}
      >
        {hubspotUrl && (
          <a className="btn btn-outline-secondary" href={hubspotUrl} target="_blank" rel="noopener">
            Open in HubSpot <BoxArrowUpRight aria-hidden="true" />
          </a>
        )}
      </Toolbar>
      <div className={styles.layout}>
        <div className={styles.main}>
          <div className="d-flex flex-wrap align-items-center gap-2">
            <FilterMenu
              label="Status"
              options={counts
                .filter((c) => !status.includes(c.status))
                .sort((a, b) => b.count - a.count)
                .map((c) => ({
                  label: c.status,
                  className: `fw-semibold ${STATUS_TEXT[c.status]}`,
                  count: c.count,
                  href: go([...status, c.status]),
                }))}
            />
            {status.map((s) => (
              <FilterPill key={s} name="Status" removeHref={go(status.filter((x) => x !== s))}>
                {s}
              </FilterPill>
            ))}
            {status.length > 0 && (
              <Link className="btn btn-link btn-sm" href={go([])}>
                Clear filters
              </Link>
            )}
            <div className="ms-auto text-body-secondary">
              {sources.size} {sources.size === 1 ? 'source' : 'sources'} requested
              {sources.size > 0 && ': '}
              {counts
                .filter((c) => c.count > 0)
                .map((c, index) => (
                  <Fragment key={c.status}>
                    {index > 0 && ' · '}
                    <span className={`fw-semibold ${STATUS_TEXT[c.status]}`}>
                      {c.count} {c.status}
                    </span>
                  </Fragment>
                ))}
            </div>
          </div>
          <Frame>
            <DataTable>
              <thead>
                <tr>
                  <th>Source</th>
                  <th>Status</th>
                  <th>Datasets</th>
                  <th>Issues</th>
                  <th>Request note</th>
                  <th>Requested</th>
                  <th className={`${actionsCell} ${styles.actions}`}>
                    <span className="visually-hidden">Actions</span>
                  </th>
                </tr>
              </thead>
              <tbody>
                {signals.map((signal) => (
                  <tr key={signal.id} className={STATUS_ROW[signal.source.status]}>
                    <td>
                      <Link href={`/plan/sources/${signal.source.id}`}>{signal.source.name}</Link>
                    </td>
                    <td>
                      <SourceStatus status={signal.source.status} />
                    </td>
                    <td className="font-monospace">
                      {signal.datasets.map((d, i) => (
                        <span key={d.name}>
                          {i > 0 && ' '}
                          <a href={d.url}>{d.name}</a>
                        </span>
                      ))}
                    </td>
                    <td className="font-monospace">
                      {signal.issues.map((issue, i) => (
                        <span key={issue.number}>
                          {i > 0 && ' '}
                          <Hint
                            text={[`#${issue.number} ${issue.state}`, issue.labels.join(', ')]
                              .filter(Boolean)
                              .join(' · ')}
                          >
                            <a href={issue.url} className={issue.state === 'closed' ? 'link-secondary' : undefined}>
                              #{issue.number}
                            </a>
                          </Hint>
                        </span>
                      ))}
                    </td>
                    <td className="text-wrap">
                      <SignalNote id={signal.id} note={signal.note} url={signal.url} locked={access.locked} />
                    </td>
                    <td className="font-monospace text-body-secondary">{signal.requested_on}</td>
                    <td className={`${actionsCell} ${styles.actions}`}>
                      <DeleteSignalButton id={signal.id} source={signal.source.name} locked={access.locked} />
                    </td>
                  </tr>
                ))}
              </tbody>
            </DataTable>
            {customer.signals.length === 0 && <EmptyState title="No signals recorded for this customer." />}
            {customer.signals.length > 0 && signals.length === 0 && (
              <EmptyState title="No requests with this status.">Remove the filter to see all of them.</EmptyState>
            )}
          </Frame>
        </div>
        <aside className={styles.aside}>
          <AddSignalForm company={company} locked={access.locked} />
        </aside>
      </div>
    </div>
  )
}
