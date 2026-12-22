import Link from 'next/link'
import Card from 'react-bootstrap/Card'
import CardHeader from 'react-bootstrap/CardHeader'
import Table from 'react-bootstrap/Table'
import { z } from 'zod'

import Toolbar from '@/components/Toolbar'
import { confirmStubAction, linkStubAction } from '@/app/plan/actions'
import { DATASET_URL } from '@/lib/datasets/constants'
import { getDb } from '@/lib/core/db'
import { formatCount, formatTime } from '@/lib/core/format'
import { PAGE_SIZE, getUnlinkedDataset, listUnlinkedDatasets, similarSources } from '@/lib/plan/sources'
import { territoryNames } from '@/lib/core/territories'
import styles from '@/styles/Unlinked.module.scss'

const Params = z.object({
  dataset: z.string().optional().catch(undefined),
  error: z.string().optional().catch(undefined),
  page: z.coerce.number().int().min(1).catch(1),
})

function href(dataset: string | undefined, page: number): string {
  const query = new URLSearchParams()
  if (dataset) query.set('dataset', dataset)
  if (page > 1) query.set('page', String(page))
  const qs = query.toString()
  return qs ? `/plan/unlinked?${qs}` : '/plan/unlinked'
}

export default async function UnlinkedPage({ searchParams }: PageProps<'/plan/unlinked'>) {
  const { dataset, error, page } = Params.parse(await searchParams)
  const db = getDb()
  const [list, territories] = await Promise.all([
    listUnlinkedDatasets(db, { limit: PAGE_SIZE, offset: (page - 1) * PAGE_SIZE }),
    territoryNames(),
  ])
  const selected =
    list.rows.find((r) => r.name === dataset) ?? (dataset && (await getUnlinkedDataset(db, dataset))) ?? list.rows[0]
  const candidates = selected ? ((await similarSources(db, selected.source_id, 10)) ?? []) : []
  const last = Math.min(page * PAGE_SIZE, list.total)

  return (
    <>
      <Toolbar
        title="Unlinked datasets"
        meta={`${formatCount(list.total)} datasets whose source is a stub`}
      />
      {error && <div className="alert alert-danger m-3 mb-0">{error}</div>}
      {!selected ? (
        <p className="p-4 text-body-secondary">No unlinked datasets. New ones appear after the next sync.</p>
      ) : (
        <div className={styles.layout}>
          <div className={styles.list}>
            <Table hover className="mb-0">
              <thead>
                <tr>
                  <th>Dataset</th>
                  <th>Title</th>
                  <th>Publisher</th>
                  <th>Country</th>
                  <th>First seen</th>
                </tr>
              </thead>
              <tbody>
                {list.rows.map((row) => (
                  <tr key={row.name} aria-selected={row.name === selected.name} className={styles.row}>
                    <td className="font-monospace">
                      <Link href={href(row.name, page)}>{row.name}</Link>
                    </td>
                    <td className={styles.clip}>{row.title}</td>
                    <td className={styles.clip}>{row.publisher_name}</td>
                    <td className="font-monospace" title={territories.get(row.publisher_country ?? '')}>
                      {row.publisher_country}
                    </td>
                    <td className="font-monospace text-body-secondary">{formatTime(row.first_seen_at).slice(0, 10)}</td>
                  </tr>
                ))}
              </tbody>
            </Table>
            <div className={styles.foot}>
              <span>
                {(page - 1) * PAGE_SIZE + 1}–{last} of {formatCount(list.total)}
              </span>
              <div className="btn-group">
                {page > 1 ? (
                  <Link className="btn btn-outline-secondary btn-sm" href={href(undefined, page - 1)}>
                    Previous
                  </Link>
                ) : (
                  <span className="btn btn-outline-secondary btn-sm disabled">Previous</span>
                )}
                {last < list.total ? (
                  <Link className="btn btn-outline-secondary btn-sm" href={href(undefined, page + 1)}>
                    Next
                  </Link>
                ) : (
                  <span className="btn btn-outline-secondary btn-sm disabled">Next</span>
                )}
              </div>
            </div>
          </div>
          <div className={styles.detail}>
            <div>
              <h2 className="font-monospace mb-1">
                <a href={`${DATASET_URL}${selected.name}/`}>{selected.name}</a>
              </h2>
              <div className="text-body-secondary">
                {selected.title}
                {selected.publisher_name && ` · ${selected.publisher_name}`} · stub source{' '}
                <Link href={`/plan/sources/${selected.source_id}`} className="font-monospace">
                  #{selected.source_id}
                </Link>
              </div>
            </div>
            <Card>
              <CardHeader className={styles.header}>Candidate sources</CardHeader>
              {candidates.length === 0 ? (
                <div className="card-body text-body-secondary">No similar sources.</div>
              ) : (
                <ul className={styles.rows}>
                  {candidates.map((c, i) => (
                    <li key={c.id}>
                      <div>
                        <Link href={`/plan/sources/${c.id}`}>{c.name}</Link>
                        <div className={styles.sub}>
                          <span className={`status-${c.status}`}>{c.status}</span>
                          {[
                            ...c.issues.map((issue) => `#${issue.number}`),
                            ...c.datasets,
                            c.signals > 0 && `${c.signals} signal${c.signals === 1 ? '' : 's'}`,
                          ]
                            .filter(Boolean)
                            .map((part) => ` · ${part}`)
                            .join('')}
                        </div>
                      </div>
                      <form action={linkStubAction.bind(null, c.id, selected.source_id)}>
                        <button
                          className={`btn btn-sm ${i === 0 ? 'btn-primary' : 'btn-outline-secondary'}`}
                          type="submit"
                          title={`Merge the stub for ${selected.name} into “${c.name}”`}
                        >
                          Merge into
                        </button>
                      </form>
                    </li>
                  ))}
                </ul>
              )}
              <div className={styles.footer}>
                <span>None of these?</span>
                <form action={confirmStubAction.bind(null, selected.source_id)}>
                  <button className="btn btn-outline-secondary btn-sm" type="submit">
                    Confirm as own source
                  </button>
                </form>
              </div>
            </Card>
          </div>
        </div>
      )}
    </>
  )
}
