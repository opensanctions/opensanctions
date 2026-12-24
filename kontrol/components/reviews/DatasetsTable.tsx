import Link from 'next/link'
import { PlayFill } from 'react-bootstrap-icons'

import DataTable, { actionsCell } from '@/components/DataTable'
import EmptyState from '@/components/EmptyState'
import Frame from '@/components/Frame'
import Hint from '@/components/Hint'
import Num from '@/components/Num'
import { startHref } from '@/lib/reviews/display'
import type { ReviewDatasetStats } from '@/lib/reviews/schemas'

/**
 * List datasets that have reviews, with how far each has got.
 *
 * `canStart` puts a button at the end of each row with reviews to do, which opens the account's first of them.
 */
export default function DatasetsTable({
  datasets,
  canStart = false,
}: {
  datasets: ReviewDatasetStats[]
  canStart?: boolean
}) {
  return (
    <div className="p-4">
      <Frame>
        <DataTable>
          <thead>
            <tr>
              <th>Dataset</th>
              <th className="text-end">To review</th>
              <th className="text-end">Accepted</th>
              <th className="text-end">Total</th>
              {canStart && (
                <th className={actionsCell}>
                  <span className="visually-hidden">Start</span>
                </th>
              )}
            </tr>
          </thead>
          <tbody>
            {datasets.map((row) => (
              <tr key={row.dataset}>
                <td className={row.todo > 0 ? undefined : 'fw-normal'}>
                  <Link href={`/reviews/${encodeURIComponent(row.dataset)}`} className="font-monospace">
                    {row.dataset}
                  </Link>
                </td>
                <td className="text-end fw-semibold">{row.todo > 0 && <Num value={row.todo} />}</td>
                <td className="text-end text-body-secondary">
                  <Num value={row.accepted} />
                </td>
                <td className="text-end text-body-secondary">
                  <Num value={row.total} />
                </td>
                {canStart && (
                  <td className={actionsCell}>
                    {row.todo > 0 && (
                      <Hint text="Start reviews">
                        <Link
                          href={startHref(row.dataset)}
                          className="btn btn-sm btn-outline-secondary border-0"
                          aria-label={`Start reviews of ${row.dataset}`}
                          prefetch={false}
                        >
                          <PlayFill aria-hidden="true" />
                        </Link>
                      </Hint>
                    )}
                  </td>
                )}
              </tr>
            ))}
          </tbody>
        </DataTable>
        {datasets.length === 0 && (
          <EmptyState title="No dataset matches.">Only datasets whose crawler asks for reviews are listed.</EmptyState>
        )}
      </Frame>
    </div>
  )
}
