import Link from 'next/link'
import { notFound } from 'next/navigation'
import Table from 'react-bootstrap/Table'

import AddSignalForm from '@/components/AddSignalForm'
import DeleteSignalButton from '@/components/DeleteSignalButton'
import SignalNote from '@/components/SignalNote'
import Icon from '@/components/Icon'
import StatusFilter from '@/components/StatusFilter'
import Toolbar from '@/components/Toolbar'
import { hubspotCompanyUrl } from '@/lib/plan/constants'
import { getDb } from '@/lib/core/db'
import type { SourceStatus } from '@/lib/core/db'
import { CustomerViewParams } from '@/lib/plan/schemas'
import { getCustomer } from '@/lib/plan/signals'
import styles from '@/styles/Customers.module.scss'

const STATUSES: SourceStatus[] = ['live', 'pending', 'closed', 'untracked', 'deprecated']

function customerHref(id: string, statuses: SourceStatus[]): string {
  const query = new URLSearchParams()
  for (const status of statuses) query.append('status', status)
  const qs = query.toString()
  return qs ? `/plan/customers/${id}?${qs}` : `/plan/customers/${id}`
}

export default async function CustomerPage({ params, searchParams }: PageProps<'/plan/customers/[id]'>) {
  const id = (await params).id
  if (!/^\d+$/.test(id)) notFound()
  const { status } = CustomerViewParams.parse(await searchParams)
  const customer = await getCustomer(getDb(), id)
  if (!customer) notFound()
  const { company } = customer
  const hubspotUrl = hubspotCompanyUrl(company.id)
  const sources = new Map(customer.signals.map((s) => [s.source.id, s.source.status]))
  const counts = STATUSES.map((s) => ({ status: s, count: [...sources.values()].filter((v) => v === s).length }))
  const signals = status.length ? customer.signals.filter((s) => status.includes(s.source.status)) : customer.signals

  return (
    <div className={styles.page}>
      <Toolbar
        title={company.name ?? company.id}
        meta={
          <>
            <Link href="/plan/customers">Customers</Link> · <span className="font-monospace">hubspot {company.id}</span>
          </>
        }
      >
        {hubspotUrl && (
          <a className="btn btn-outline-secondary" href={hubspotUrl} target="_blank" rel="noopener">
            Open in HubSpot
            <Icon name="external" />
          </a>
        )}
      </Toolbar>
      <div className={styles.layout}>
        <div className={styles.main}>
          <div className={styles.filters}>
            <StatusFilter
              options={counts
                .filter((c) => !status.includes(c.status))
                .sort((a, b) => b.count - a.count)
                .map((c) => ({ name: c.status, count: c.count, href: customerHref(id, [...status, c.status]) }))}
              pills={status.map((s) => ({ name: s, href: customerHref(id, status.filter((x) => x !== s)) }))}
              clearHref={status.length ? customerHref(id, []) : undefined}
            />
            <div className={styles.summary}>
              {sources.size} {sources.size === 1 ? 'source' : 'sources'} requested
              {sources.size > 0 && ': '}
              {counts
                .filter((c) => c.count > 0)
                .map((c, i) => (
                  <span key={c.status}>
                    {i > 0 && ' · '}
                    <span className={`status-${c.status}`}>
                      {c.count} {c.status}
                    </span>
                  </span>
                ))}
            </div>
          </div>
          <div className={styles.frame}>
            <Table hover className="mb-0">
              <thead>
                <tr>
                  <th>Source</th>
                  <th>Status</th>
                  <th>Datasets</th>
                  <th>Issues</th>
                  <th>Request note</th>
                  <th>Requested</th>
                  <th className={styles.actions}>
                    <span className="visually-hidden">Actions</span>
                  </th>
                </tr>
              </thead>
              <tbody>
                {signals.map((signal) => (
                  <tr key={signal.id} className={`row-${signal.source.status}`}>
                    <td>
                      <Link href={`/plan/sources/${signal.source.id}`}>{signal.source.name}</Link>
                    </td>
                    <td>
                      <span className={`status-${signal.source.status}`}>{signal.source.status}</span>
                    </td>
                    <td className="font-monospace">
                      {signal.datasets.map((d, i) => (
                        <span key={d.name}>
                          {i > 0 && ' '}
                          <a href={d.url}>{d.name}</a>
                        </span>
                      ))}
                    </td>
                    <td className={`font-monospace ${styles.issues}`}>
                      {signal.issues.map((issue, i) => (
                        <span key={issue.number}>
                          {i > 0 && ' '}
                          <a
                            href={issue.url}
                            className={issue.state === 'closed' ? styles.closed : undefined}
                            title={[`#${issue.number} ${issue.state}`, issue.labels.join(', ')].filter(Boolean).join(' · ')}
                          >
                            #{issue.number}
                          </a>
                        </span>
                      ))}
                    </td>
                    <td className={styles.wrap}>
                      <SignalNote id={signal.id} note={signal.note} url={signal.url} />
                    </td>
                    <td className="font-monospace text-body-secondary">{signal.requested_on}</td>
                    <td className={styles.actions}>
                      <DeleteSignalButton id={signal.id} source={signal.source.name} />
                    </td>
                  </tr>
                ))}
              </tbody>
            </Table>
            {customer.signals.length === 0 && <div className={styles.empty}>No signals recorded for this customer.</div>}
            {customer.signals.length > 0 && signals.length === 0 && (
              <div className={styles.empty}>
                <strong>No requests with this status.</strong> Remove the filter to see all of them.
              </div>
            )}
          </div>
        </div>
        <aside className={styles.aside}>
          <AddSignalForm company={company} />
        </aside>
      </div>
    </div>
  )
}
