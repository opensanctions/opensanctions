import Link from 'next/link'
import Table from 'react-bootstrap/Table'

import AddSignalForm from '@/components/AddSignalForm'
import Toolbar from '@/components/Toolbar'
import { getDb } from '@/lib/core/db'
import type { SourceStatus } from '@/lib/core/db'
import { formatCount } from '@/lib/core/format'
import { listCustomers } from '@/lib/plan/signals'
import styles from '@/styles/Customers.module.scss'

const STATUSES: SourceStatus[] = ['live', 'pending', 'closed', 'untracked', 'deprecated']

// The list is read per request; without this the build tries to render it, and so to reach the database.
export const dynamic = 'force-dynamic'

export default async function CustomersPage() {
  const customers = (await listCustomers(getDb()))
    .map((c) => {
      const statuses: Partial<Record<SourceStatus, number>> = {}
      for (const s of c.signals) statuses[s.source.status] = (statuses[s.source.status] ?? 0) + 1
      return { id: c.id, name: c.name, total: c.signals.length, statuses }
    })
    .sort((a, b) => b.total - a.total || (a.name ?? a.id).localeCompare(b.name ?? b.id))

  return (
    <div className={styles.page}>
      <Toolbar title="Customers" meta={`${formatCount(customers.length)} ${customers.length === 1 ? 'customer' : 'customers'} with signals`} />
      <div className={styles.layout}>
        <div className={styles.main}>
          <div className={styles.frame}>
            <Table hover className="mb-0">
              <thead>
                <tr>
                  <th>Customer</th>
                  <th className={styles.num}>Signals</th>
                  {STATUSES.map((s) => (
                    <th key={s} className={styles.num}>
                      <span className={`status-${s}`}>{s.charAt(0).toUpperCase() + s.slice(1)}</span>
                    </th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {customers.map((c) => (
                  <tr key={c.id}>
                    <td>
                      <Link href={`/plan/customers/${c.id}`}>{c.name ?? c.id}</Link>
                    </td>
                    <td className={styles.num}>{c.total}</td>
                    {STATUSES.map((s) => (
                      <td key={s} className={styles.num}>
                        {c.statuses[s] && (
                          <Link className={`status-${s}`} href={`/plan/customers/${c.id}?status=${s}`} title={`Show ${s} requests`}>
                            {c.statuses[s]}
                          </Link>
                        )}
                      </td>
                    ))}
                  </tr>
                ))}
              </tbody>
            </Table>
            {customers.length === 0 && <div className={styles.empty}>No signals recorded yet.</div>}
            <div className={styles.foot}>
              <span>{customers.length > 0 ? `1–${customers.length} of ${customers.length}` : '0 of 0'}</span>
            </div>
          </div>
        </div>
        <aside className={styles.aside}>
          <AddSignalForm />
        </aside>
      </div>
    </div>
  )
}
