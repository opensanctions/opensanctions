import Link from 'next/link'
import { notFound, redirect } from 'next/navigation'
import Card from 'react-bootstrap/Card'
import CardBody from 'react-bootstrap/CardBody'
import CardHeader from 'react-bootstrap/CardHeader'
import Table from 'react-bootstrap/Table'

import EventLog from '@/components/EventLog'
import IssueLabel from '@/components/IssueLabel'
import MergeButton from '@/components/MergeButton'
import SignalNote from '@/components/SignalNote'
import Toolbar from '@/components/Toolbar'
import { DATASET_URL } from '@/lib/datasets/constants'
import { getDb } from '@/lib/core/db'
import { formatTime } from '@/lib/core/format'
import { labelColors } from '@/lib/plan/github'
import { getSourceView, similarSources } from '@/lib/plan/sources'
import { SYSTEM_USER_EMAIL } from '@/lib/plan/sync'
import styles from '@/styles/Source.module.scss'

function Panel({ title, count, children }: { title: string; count?: number; children: React.ReactNode }) {
  return (
    <Card>
      <CardHeader className={styles.header}>
        <span>{title}</span>
        {count !== undefined && <span className="badge">{count}</span>}
      </CardHeader>
      {children}
    </Card>
  )
}

export default async function SourcePage({ params }: PageProps<'/plan/sources/[id]'>) {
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
        meta={
          <>
            <Link href="/plan/sources">Sources</Link> · <span className={`badge status-${source.status}`}>{source.status}</span>
            {source.stub && <> <span className="badge">stub</span></>} ·{' '}
            <span className="font-monospace">#{source.id}</span>
            {source.published && (
              <>
                {' '}
                · published <span className="font-monospace">{source.published}</span>
              </>
            )}
          </>
        }
      />
      <div className={styles.layout}>
        <div className={styles.main}>
          <Panel title="Issues" count={view.issues.length}>
            {view.issues.length > 0 && (
              <Table className={styles.table}>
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
                      <td className={styles.wrap}>{issue.title}</td>
                      <td>{issue.state}</td>
                      <td className={styles.labels}>
                        {issue.labels.map((l) => (
                          <IssueLabel key={l} name={l} color={colors.get(l)} />
                        ))}
                      </td>
                      <td className="font-monospace text-body-secondary">{formatTime(issue.github_updated_at)}</td>
                    </tr>
                  ))}
                </tbody>
              </Table>
            )}
          </Panel>
          <Panel title="Datasets" count={view.datasets.length}>
            {view.datasets.length > 0 && (
              <Table className={styles.table}>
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
                      <td className={styles.wrap}>{dataset.title}</td>
                      <td className={styles.wrap}>{dataset.publisher_name}</td>
                      <td>{dataset.deprecated ? 'deprecated' : 'published'}</td>
                      <td className="font-monospace">{dataset.published_on}</td>
                      <td className="font-monospace text-body-secondary">
                        {dataset.linked_by === SYSTEM_USER_EMAIL ? 'sync' : dataset.linked_by?.split('@')[0]}
                        {dataset.linked_at && ` · ${formatTime(dataset.linked_at).slice(0, 10)}`}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </Table>
            )}
          </Panel>
          <Panel title="Signals" count={view.signals.length}>
            {view.signals.length > 0 && (
              <Table className={styles.table}>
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
                        <Link href={`/plan/customers/${signal.company.id}`}>{signal.company.name ?? signal.company.id}</Link>
                      </td>
                      <td className={styles.wrap}>
                        <SignalNote id={signal.id} note={signal.note} url={signal.url} />
                      </td>
                      <td className="font-monospace">{signal.created_by.split('@')[0]}</td>
                      <td className="font-monospace text-body-secondary">{signal.requested_on}</td>
                    </tr>
                  ))}
                </tbody>
              </Table>
            )}
          </Panel>
          <Panel title="Aliases" count={view.aliases.length}>
            <CardBody className={styles.chips}>
              {view.aliases.map((alias) => (
                <span key={alias} className="badge">
                  {alias}
                </span>
              ))}
            </CardBody>
          </Panel>
        </div>
        <div className={styles.side}>
          <Panel title="Territories">
            <CardBody className={styles.chips}>
              {view.territories.map((t) => (
                <span key={t.code} className="badge">
                  <span className="font-monospace">{t.code}</span> {t.name}
                </span>
              ))}
            </CardBody>
          </Panel>
          <Panel title="Similar sources">
            {similar && similar.length > 0 && (
              <ul className={styles.rows}>
                {similar.map((s) => (
                  <li key={s.id} className={styles.similar}>
                    <div>
                      <Link href={`/plan/sources/${s.id}`}>{s.name}</Link>
                      <div className={styles.sub}>
                        <span className={`status-${s.status}`}>{s.status}</span>
                        {s.issues.map((i) => ` · #${i.number}`).join('')}
                        {s.datasets.length > 0 && ` · ${s.datasets.join(', ')}`}
                      </div>
                    </div>
                    <MergeButton target={{ id: source.id, name: source.name }} source={s} />
                  </li>
                ))}
              </ul>
            )}
          </Panel>
          <Panel title="History">
            <EventLog events={view.events} merged={new Map(view.merged.map((m) => [m.id, m.name]))} />
          </Panel>
        </div>
      </div>
    </>
  )
}
