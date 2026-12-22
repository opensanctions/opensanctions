import Link from 'next/link'
import { Fragment } from 'react'
import Table from 'react-bootstrap/Table'

import Icon from '@/components/Icon'
import Toolbar from '@/components/Toolbar'
import { DATASET_URL } from '@/lib/datasets/constants'
import { getDb } from '@/lib/core/db'
import { formatCount, linkLabel } from '@/lib/core/format'
import { deliveredDatasets } from '@/lib/plan/sources'
import styles from '@/styles/Delivered.module.scss'

const WINDOWS = [30, 60, 90]
const DEFAULT_DAYS = 60

export default async function DeliveredPage({ searchParams }: PageProps<'/plan/delivered'>) {
  const requested = Number((await searchParams).days)
  const days = WINDOWS.includes(requested) ? requested : DEFAULT_DAYS
  const rows = await deliveredDatasets(getDb(), days)
  const customers = new Set(rows.flatMap((r) => r.customers.map((c) => c.id))).size

  return (
    <>
      <Toolbar
        title="Delivered requests"
        meta={`Datasets published in the last ${days} days that customers asked for · ${formatCount(rows.length)} ${
          rows.length === 1 ? 'dataset' : 'datasets'
        }, ${formatCount(customers)} ${customers === 1 ? 'customer' : 'customers'} to tell`}
      >
        <div className="btn-group">
          {WINDOWS.map((w) => (
            <Link
              key={w}
              href={w === DEFAULT_DAYS ? '/plan/delivered' : `/plan/delivered?days=${w}`}
              className={`btn btn-outline-secondary btn-sm ${w === days ? 'active' : ''}`}
              aria-current={w === days ? 'page' : undefined}
            >
              {w} days
            </Link>
          ))}
        </div>
      </Toolbar>
      <div className={styles.body}>
        <div className={styles.frame}>
          <Table hover className="mb-0">
            <thead>
              <tr>
                <th>Published</th>
                <th>Dataset</th>
                <th>Source</th>
                <th className={styles.num}>Signals</th>
                <th>Customers to tell</th>
              </tr>
            </thead>
            <tbody>
              {rows.map((row) => (
                <tr key={row.name}>
                  <td className="font-monospace text-body-secondary">{row.published_on}</td>
                  <td>
                    <a className="font-monospace" href={`${DATASET_URL}${row.name}/`}>
                      {row.name}
                    </a>
                    <div className={styles.sub}>{row.title}</div>
                  </td>
                  <td>
                    <Link href={`/plan/sources/${row.source.id}`}>{row.source.name}</Link>
                  </td>
                  <td className={styles.num}>{row.signals}</td>
                  <td className={styles.wrap}>
                    {row.customers.map((c, i) => (
                      <Fragment key={c.id}>
                        {i > 0 && ', '}
                        <span className={styles.customer}>
                          <Link href={`/plan/customers/${c.id}`}>{c.name ?? c.id}</Link>
                          {c.url && (
                            <a
                              className={styles.signalLink}
                              href={c.url}
                              target="_blank"
                              rel="noopener"
                              aria-label={linkLabel(c.url)}
                              title={linkLabel(c.url)}
                            >
                              <Icon name="link" className={styles.icon} />
                            </a>
                          )}
                        </span>
                      </Fragment>
                    ))}
                  </td>
                </tr>
              ))}
            </tbody>
          </Table>
          {rows.length === 0 && (
            <div className={styles.empty}>No requested datasets published in the last {days} days.</div>
          )}
        </div>
      </div>
    </>
  )
}
