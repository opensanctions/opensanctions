import Link from 'next/link'
import { notFound, redirect } from 'next/navigation'
import { Card, CardBody, CardHeader, ListGroup, ListGroupItem } from 'react-bootstrap'

import DataTable from '@/components/DataTable'
import IssueLabel from '@/components/plan/IssueLabel'
import SignalNote from '@/components/plan/SignalNote'
import SourceHistory from '@/components/plan/SourceHistory'
import SourceMerge from '@/components/plan/SourceMerge'
import SourceStatus from '@/components/plan/SourceStatus'
import Stamp from '@/components/Stamp'
import NoAccess from '@/components/NoAccess'
import Toolbar from '@/components/Toolbar'
import { pageAccess } from '@/lib/core/auth'
import { getDb } from '@/lib/core/db'
import { formatCount } from '@/lib/core/format'
import { DATASET_URL } from '@/lib/datasets/constants'
import { PLAN_CRUMB } from '@/lib/plan/constants'
import { labelColors } from '@/lib/plan/github'
import { getSourceView, similarSources } from '@/lib/plan/sources'
import styles from '@/styles/plan/Source.module.scss'

function Panel({ title, count, children }: React.PropsWithChildren<{ title: string; count?: number }>) {
  return (
    <Card>
      <CardHeader>
        {title}
        {count !== undefined && <span className="badge">{formatCount(count)}</span>}
      </CardHeader>
      {children}
    </Card>
  )
}

export default async function SourcePage({ params }: PageProps<'/plan/sources/[id]'>) {
  const access = await pageAccess('plan:read', 'plan:write')
  if (!access) return <NoAccess area="planning" role="viewer" />
  const id = Number((await params).id)
  if (!Number.isSafeInteger(id)) notFound()
  const db = getDb()
  const view = await getSourceView(db, id)
  if (!view) notFound()
  if ('redirect' in view) redirect(`/plan/sources/${view.redirect}`)
  const [similar, colors] = await Promise.all([similarSources(db, id, 5), labelColors()])
  const { source } = view

  return (
    <>
      <Toolbar
        title={source.name}
        parents={[PLAN_CRUMB, { href: '/plan/sources', label: 'Sources' }]}
        meta={`#${source.id}`}
      >
        {source.published && (
          <span className="text-body-secondary">
            published <span className="font-monospace">{source.published}</span>
          </span>
        )}
        {source.stub && <span className="badge">stub</span>}
        <SourceStatus status={source.status} />
      </Toolbar>
      <div className={styles.layout}>
        <div className={styles.main}>
          <Panel title="Issues" count={view.issues.length}>
            {view.issues.length > 0 && (
              <DataTable kind="log">
                <thead>
                  <tr>
                    <th>Issue</th>
                    <th>Title</th>
                    <th>State</th>
                    <th>Labels</th>
                    <th>Updated</th>
                  </tr>
                </thead>
                <tbody>
                  {view.issues.map((issue) => (
                    <tr key={issue.number}>
                      <td className="font-monospace">
                        <a href={issue.url}>#{issue.number}</a>
                      </td>
                      <td>{issue.title}</td>
                      <td>{issue.state}</td>
                      <td>
                        <span className="d-inline-flex gap-1">
                          {issue.labels.map((l) => (
                            <IssueLabel key={l} name={l} color={colors.get(l)} />
                          ))}
                        </span>
                      </td>
                      <td>
                        <Stamp at={issue.github_updated_at} />
                      </td>
                    </tr>
                  ))}
                </tbody>
              </DataTable>
            )}
          </Panel>
          <Panel title="Datasets" count={view.datasets.length}>
            {view.datasets.length > 0 && (
              <DataTable kind="log">
                <thead>
                  <tr>
                    <th>Name</th>
                    <th>Title</th>
                    <th>Publisher</th>
                    <th>Status</th>
                    <th>Published</th>
                    <th>Linked</th>
                  </tr>
                </thead>
                <tbody>
                  {view.datasets.map((dataset) => (
                    <tr key={dataset.name}>
                      <td className="font-monospace">
                        <a href={`${DATASET_URL}${dataset.name}/`}>{dataset.name}</a>
                      </td>
                      <td>{dataset.title}</td>
                      <td>{dataset.publisher_name}</td>
                      <td>{dataset.deprecated ? 'deprecated' : 'published'}</td>
                      <td className="font-monospace">{dataset.published_on}</td>
                      <td className="text-body-secondary text-nowrap">
                        {dataset.linked_by?.split('@')[0]}
                        {dataset.linked_at && (
                          <>
                            {' · '}
                            <Stamp at={dataset.linked_at} />
                          </>
                        )}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </DataTable>
            )}
          </Panel>
          <Panel title="Signals" count={view.signals.length}>
            {view.signals.length > 0 && (
              <DataTable kind="log">
                <thead>
                  <tr>
                    <th>Customer</th>
                    <th>Note</th>
                    <th>Added by</th>
                    <th>Requested</th>
                  </tr>
                </thead>
                <tbody>
                  {view.signals.map((signal) => (
                    <tr key={signal.id}>
                      <td>
                        <Link href={`/plan/customers/${signal.company.id}`}>
                          {signal.company.name ?? signal.company.id}
                        </Link>
                      </td>
                      <td>
                        <SignalNote id={signal.id} note={signal.note} url={signal.url} locked={access.locked} />
                      </td>
                      <td className="font-monospace">{signal.created_by.split('@')[0]}</td>
                      <td className="font-monospace text-body-secondary">{signal.requested_on}</td>
                    </tr>
                  ))}
                </tbody>
              </DataTable>
            )}
          </Panel>
          <Panel title="Aliases" count={view.aliases.length}>
            {view.aliases.length > 0 && (
              <CardBody className="d-flex flex-wrap gap-2">
                {view.aliases.map((alias) => (
                  <span key={alias} className="badge">
                    {alias}
                  </span>
                ))}
              </CardBody>
            )}
          </Panel>
        </div>
        <div className={styles.side}>
          <Panel title="Territories">
            {view.territories.length > 0 && (
              <CardBody className="d-flex flex-wrap gap-2">
                {view.territories.map((t) => (
                  <span key={t.code} className="badge">
                    <span className="font-monospace">{t.code}</span> {t.name}
                  </span>
                ))}
              </CardBody>
            )}
          </Panel>
          <Panel title="Similar sources">
            {similar && similar.length > 0 && (
              <ListGroup variant="flush">
                {similar.map((s) => (
                  <ListGroupItem key={s.id} className="d-flex align-items-center gap-2">
                    <div className="flex-fill">
                      <Link href={`/plan/sources/${s.id}`}>{s.name}</Link>
                      <div className="small text-body-secondary">
                        {s.status}
                        {s.issues.map((i) => ` · #${i.number}`).join('')}
                        {s.datasets.length > 0 && ` · ${s.datasets.join(', ')}`}
                      </div>
                    </div>
                    <SourceMerge target={{ id: source.id, name: source.name }} source={s} locked={access.locked} />
                  </ListGroupItem>
                ))}
              </ListGroup>
            )}
          </Panel>
          <Panel title="History">
            <SourceHistory events={view.events} merged={new Map(view.merged.map((m) => [m.id, m.name]))} />
          </Panel>
        </div>
      </div>
    </>
  )
}
