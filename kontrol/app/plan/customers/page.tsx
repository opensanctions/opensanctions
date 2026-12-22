import Link from 'next/link'

import DataTable from '@/components/DataTable'
import EmptyState from '@/components/EmptyState'
import Frame from '@/components/Frame'
import Hint from '@/components/Hint'
import Num from '@/components/Num'
import AddSignalForm from '@/components/plan/AddSignalForm'
import { STATUS_TEXT } from '@/components/plan/SourceStatus'
import NoAccess from '@/components/NoAccess'
import Toolbar from '@/components/Toolbar'
import { pageAccess } from '@/lib/core/auth'
import { getDb } from '@/lib/core/db'
import { formatCount } from '@/lib/core/format'
import { PLAN_CRUMB } from '@/lib/plan/constants'
import type { SourceStatus } from '@/lib/plan/schemas'
import { listCustomers } from '@/lib/plan/signals'
import styles from '@/styles/plan/Customers.module.scss'

const STATUSES: SourceStatus[] = ['live', 'pending', 'closed', 'untracked', 'deprecated']

// The list is read per request; without this the build tries to render it, and so to reach the database.
export const dynamic = 'force-dynamic'

export default async function CustomersPage() {
  const access = await pageAccess('plan:read', 'plan:write')
  if (!access) return <NoAccess area="planning" role="viewer" />
  const customers = (await listCustomers(getDb()))
    .map((c) => {
      const statuses: Partial<Record<SourceStatus, number>> = {}
      for (const s of c.signals) statuses[s.source.status] = (statuses[s.source.status] ?? 0) + 1
      return { id: c.id, name: c.name, total: c.signals.length, statuses }
    })
    .sort((a, b) => b.total - a.total || (a.name ?? a.id).localeCompare(b.name ?? b.id))

  return (
    <div className={styles.page}>
      <Toolbar title="Customers" parents={[PLAN_CRUMB]} meta={formatCount(customers.length)} />
      <div className={styles.layout}>
        <div className={styles.main}>
          <Frame>
            <DataTable>
              <thead>
                <tr>
                  <th>Customer</th>
                  <th className="text-end">Signals</th>
                  {STATUSES.map((s) => (
                    <th key={s} className={`text-end text-capitalize ${STATUS_TEXT[s]}`}>
                      {s}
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
                    <td className="text-end">
                      <Num value={c.total} />
                    </td>
                    {STATUSES.map((s) => (
                      <td key={s} className="text-end">
                        {c.statuses[s] && (
                          <Hint text={`Show ${s} requests`}>
                            <Link href={`/plan/customers/${c.id}?status=${s}`} className={`font-monospace fw-semibold ${STATUS_TEXT[s]}`}>
                              {c.statuses[s]}
                            </Link>
                          </Hint>
                        )}
                      </td>
                    ))}
                  </tr>
                ))}
              </tbody>
            </DataTable>
            {customers.length === 0 && <EmptyState title="No signals recorded yet." />}
          </Frame>
        </div>
        <aside className={styles.aside}>
          <AddSignalForm locked={access.locked} />
        </aside>
      </div>
    </div>
  )
}
