'use client'

import Link from 'next/link'
import { useState } from 'react'

import DataTable from '@/components/DataTable'
import EmptyState from '@/components/EmptyState'
import FilterBar from '@/components/FilterBar'
import Frame from '@/components/Frame'
import Num from '@/components/Num'
import SearchInput from '@/components/SearchInput'
import type { ReviewDatasetStats } from '@/lib/reviews/schemas'
import styles from '@/styles/reviews/Reviews.module.scss'

/**
 * List the datasets that have reviews, with how far each has got, and narrow them by name as you type.
 *
 * All of them are loaded, so the filter works in the browser and is not part of the URL.
 */
export default function DatasetsTable({ datasets }: { datasets: ReviewDatasetStats[] }) {
  const [filter, setFilter] = useState('')
  const shown = datasets.filter((dataset) => dataset.dataset.includes(filter.trim().toLowerCase()))
  return (
    <>
      <FilterBar>
        <SearchInput label="Filter datasets" placeholder="Filter datasets" value={filter} onChange={setFilter} />
      </FilterBar>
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
              {shown.map((row) => (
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
          {shown.length === 0 && (
            <EmptyState title="No dataset matches.">Only datasets whose crawler asks for reviews are listed.</EmptyState>
          )}
        </Frame>
      </div>
    </>
  )
}
