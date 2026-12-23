import Link from 'next/link'

import DataTable from '@/components/DataTable'
import EmptyState from '@/components/EmptyState'
import Frame from '@/components/Frame'
import Num from '@/components/Num'
import type { ReviewDatasetStats } from '@/lib/reviews/schemas'
import styles from '@/styles/reviews/Reviews.module.scss'

/** List datasets that have reviews, with how far each has got. */
export default function DatasetsTable({ datasets }: { datasets: ReviewDatasetStats[] }) {
  return (
    <div className={`p-4 ${styles.index}`}>
      <Frame>
        <DataTable>
          <thead>
            <tr>
              <th>Dataset</th>
              <th className="text-end">To review</th>
              <th className="text-end">Accepted</th>
              <th className="text-end">Total</th>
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
