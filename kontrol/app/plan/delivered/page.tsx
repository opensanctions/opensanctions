import Link from 'next/link'
import { Fragment } from 'react'
import { Link45deg } from 'react-bootstrap-icons'

import DataTable from '@/components/DataTable'
import EmptyState from '@/components/EmptyState'
import Frame from '@/components/Frame'
import Hint from '@/components/Hint'
import Num from '@/components/Num'
import NoAccess from '@/components/NoAccess'
import Toolbar from '@/components/Toolbar'
import { pageAccess } from '@/lib/core/auth'
import { getDb } from '@/lib/core/db'
import { parse } from '@/lib/core/schemas'
import { viewHref } from '@/lib/core/view'
import { formatCount, linkLabel } from '@/lib/core/format'
import { DATASET_URL } from '@/lib/datasets/constants'
import { PLAN_CRUMB } from '@/lib/plan/constants'
import { DeliveredQuery } from '@/lib/plan/schemas'
import { deliveredDatasets } from '@/lib/plan/sources'

const WINDOWS = [30, 60, 90]
// The window the bare URL shows, which is the default of `DeliveredQuery`.
const DEFAULT_DAYS = 60

export default async function DeliveredPage({ searchParams }: PageProps<'/plan/delivered'>) {
  const access = await pageAccess('plan:read', 'plan:write')
  if (!access) return <NoAccess area="planning" role="viewer" />
  const { days } = parse(DeliveredQuery, await searchParams)
  const rows = await deliveredDatasets(getDb(), days)
  const customers = new Set(rows.flatMap((r) => r.customers.map((c) => c.id))).size

  return (
    <>
      <Toolbar title="Delivered requests" parents={[PLAN_CRUMB]} meta={formatCount(rows.length)}>
        <span className="text-body-secondary">
          Requested datasets published in the last {days} days · {formatCount(customers)}{' '}
          {customers === 1 ? 'customer' : 'customers'} to tell
        </span>
        <div className="btn-group">
          {WINDOWS.map((w) => (
            <Link
              key={w}
              href={viewHref('/plan/delivered', { days: w === DEFAULT_DAYS ? undefined : w })}
              className={`btn btn-outline-secondary ${w === days ? 'active' : ''}`}
              aria-current={w === days ? 'page' : undefined}
            >
              {w} days
            </Link>
          ))}
        </div>
      </Toolbar>
      <div className="p-4">
        <Frame>
          <DataTable align="top">
            <thead>
              <tr>
                <th>Dataset</th>
                <th>Published</th>
                <th>Source</th>
                <th className="text-end">Signals</th>
                <th>Customers to tell</th>
              </tr>
            </thead>
            <tbody>
              {rows.map((row) => (
                <tr key={row.name}>
                  <td>
                    <a className="font-monospace" href={`${DATASET_URL}${row.name}/`}>
                      {row.name}
                    </a>
                    <div className="small fw-normal text-body-secondary">{row.title}</div>
                  </td>
                  <td className="font-monospace text-body-secondary">{row.published_on}</td>
                  <td>
                    <Link href={`/plan/sources/${row.source.id}`}>{row.source.name}</Link>
                  </td>
                  <td className="text-end">
                    <Num value={row.signals} />
                  </td>
                  <td className="text-wrap">
                    {row.customers.map((c, i) => (
                      <Fragment key={c.id}>
                        {i > 0 && ', '}
                        <span className="text-nowrap">
                          <Link href={`/plan/customers/${c.id}`}>{c.name ?? c.id}</Link>
                          {c.url && (
                            <Hint text={linkLabel(c.url)}>
                              <a
                                className="ms-1 link-secondary"
                                href={c.url}
                                target="_blank"
                                rel="noopener"
                                aria-label={linkLabel(c.url)}
                              >
                                <Link45deg aria-hidden="true" />
                              </a>
                            </Hint>
                          )}
                        </span>
                      </Fragment>
                    ))}
                  </td>
                </tr>
              ))}
            </tbody>
          </DataTable>
          {rows.length === 0 && <EmptyState title={`No requested datasets published in the last ${days} days.`} />}
        </Frame>
      </div>
    </>
  )
}
