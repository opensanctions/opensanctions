import Link from 'next/link'
import { Alert, Button, Card, CardBody, CardFooter, CardHeader, ListGroup, ListGroupItem } from 'react-bootstrap'
import { z } from 'zod'

import { confirmStubAction, linkStubAction } from '@/app/plan/actions'
import DataTable from '@/components/DataTable'
import Hint from '@/components/Hint'
import Locked from '@/components/Locked'
import Notice from '@/components/Notice'
import Pager from '@/components/Pager'
import Stamp from '@/components/Stamp'
import NoAccess from '@/components/NoAccess'
import Toolbar from '@/components/Toolbar'
import { pageAccess } from '@/lib/core/auth'
import { getDb } from '@/lib/core/db'
import { formatCount } from '@/lib/core/format'
import { territoryNames } from '@/lib/core/territories'
import { DATASET_URL } from '@/lib/datasets/constants'
import { PLAN_CRUMB } from '@/lib/plan/constants'
import { PAGE_SIZE, getUnlinkedDataset, listUnlinkedDatasets, similarSources } from '@/lib/plan/sources'
import styles from '@/styles/plan/Unlinked.module.scss'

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
  const access = await pageAccess('plan:read', 'plan:write')
  if (!access) return <NoAccess area="planning" role="viewer" />
  const { dataset, error, page } = Params.parse(await searchParams)
  const db = getDb()
  const [list, territories] = await Promise.all([
    listUnlinkedDatasets(db, {
      limit: PAGE_SIZE,
      offset: (page - 1) * PAGE_SIZE,
    }),
    territoryNames(),
  ])
  const selected =
    list.rows.find((r) => r.name === dataset) ?? (dataset && (await getUnlinkedDataset(db, dataset))) ?? list.rows[0]
  const candidates = selected ? ((await similarSources(db, selected.source_id, 10)) ?? []) : []

  return (
    <>
      <Toolbar title="Linking queue" parents={[PLAN_CRUMB]} meta={formatCount(list.total)} />
      {error && (
        <Alert variant="danger" className="m-3">
          {error}
        </Alert>
      )}
      {!selected ? (
        <Notice>No unlinked datasets. New ones appear after the next sync.</Notice>
      ) : (
        <div className={styles.layout}>
          <div className={styles.list}>
            <DataTable>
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
                {list.rows.map((row) => {
                  const current = row.name === selected.name
                  return (
                    <tr key={row.name} aria-selected={current} className={current ? 'table-active' : undefined}>
                      <td className="font-monospace">
                        <Link href={href(row.name, page)}>{row.name}</Link>
                      </td>
                      <td className={styles.clip}>{row.title}</td>
                      <td className={styles.clip}>{row.publisher_name}</td>
                      <td>
                        {row.publisher_country && (
                          <Hint text={territories.get(row.publisher_country) ?? row.publisher_country}>
                            <span className="font-monospace">{row.publisher_country}</span>
                          </Hint>
                        )}
                      </td>
                      <td>
                        <Stamp at={row.first_seen_at} />
                      </td>
                    </tr>
                  )
                })}
              </tbody>
            </DataTable>
            <Pager
              offset={(page - 1) * PAGE_SIZE}
              limit={PAGE_SIZE}
              total={list.total}
              hrefFor={(offset) => href(undefined, offset / PAGE_SIZE + 1)}
            />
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
              <CardHeader>Candidate sources</CardHeader>
              {candidates.length === 0 ? (
                <CardBody className="text-body-secondary">No similar sources.</CardBody>
              ) : (
                <ListGroup variant="flush">
                  {candidates.map((c, i) => (
                    <ListGroupItem key={c.id} className="d-flex align-items-center gap-2">
                      <div className="flex-fill">
                        <Link href={`/plan/sources/${c.id}`}>{c.name}</Link>
                        <div className="small text-body-secondary">
                          {[
                            c.status,
                            ...c.issues.map((issue) => `#${issue.number}`),
                            ...c.datasets,
                            c.signals > 0 && `${c.signals} signal${c.signals === 1 ? '' : 's'}`,
                          ]
                            .filter(Boolean)
                            .join(' · ')}
                        </div>
                      </div>
                      <form action={linkStubAction.bind(null, c.id, selected.source_id)}>
                        <Hint text={access.locked ?? `Merge the stub for ${selected.name} into “${c.name}”`}>
                          <Button
                            type="submit"
                            size="sm"
                            variant={i === 0 ? 'primary' : 'outline-secondary'}
                            disabled={access.locked !== undefined}
                          >
                            Merge into
                          </Button>
                        </Hint>
                      </form>
                    </ListGroupItem>
                  ))}
                </ListGroup>
              )}
              <CardFooter className="d-flex align-items-center justify-content-between small text-body-secondary">
                <span>None of these?</span>
                <form action={confirmStubAction.bind(null, selected.source_id)}>
                  <Locked why={access.locked}>
                    <Button type="submit" size="sm" variant="outline-secondary">
                      Confirm as own source
                    </Button>
                  </Locked>
                </form>
              </CardFooter>
            </Card>
          </div>
        </div>
      )}
    </>
  )
}
