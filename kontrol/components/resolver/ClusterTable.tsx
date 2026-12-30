'use client'

import { useState, useSyncExternalStore } from 'react'
import { Table } from 'react-bootstrap'
import { ChevronDown, ChevronRight } from 'react-bootstrap-icons'

import EmptyState from '@/components/EmptyState'
import FilterBar from '@/components/FilterBar'
import Hint from '@/components/Hint'
import CopyId from '@/components/resolver/CopyId'
import { DecisionTime, DecisionUser } from '@/components/resolver/parts'
import StatementRows from '@/components/resolver/StatementRows'
import Stamp from '@/components/Stamp'
import { formatCount } from '@/lib/core/format'
import { isNkId } from '@/lib/core/nomenklatura'
import type { FilteredLine } from '@/lib/resolver/display'
import type { Member } from '@/lib/resolver/schemas'
import styles from '@/styles/resolver/Resolver.module.scss'

/** A line with the record it stands for and what is notable about that record. */
export type ClusterRow = FilteredLine & { member: Member; note: string; stale: string[] }

function onHash(listener: () => void) {
  window.addEventListener('hashchange', listener)
  return () => window.removeEventListener('hashchange', listener)
}

/** The ID the URL's fragment names: the line a reader was sent to. */
function useSelected(): string {
  return useSyncExternalStore(
    onHash,
    () => decodeURIComponent(window.location.hash.slice(1)),
    () => '',
  )
}

/**
 * Show an entity as the tree of decisions that joined its IDs, each record's statements under its line.
 *
 * Which lines are open is the reader's own and lasts as long as the page; `open` is how they start. The line
 * named by the URL's fragment is selected and starts open. `children` are the view's filters.
 */
export default function ClusterTable({
  rows,
  open,
  children,
}: React.PropsWithChildren<{ rows: ClusterRow[]; open: boolean }>) {
  const selected = useSelected()
  const [all, setAll] = useState<boolean | null>(null)
  const [own, setOwn] = useState<Record<string, boolean>>({})
  const opens = (row: ClusterRow) => !row.again && (row.statements.length > 0 || row.stale.length > 0)
  const isOpen = (row: ClusterRow) => opens(row) && (own[row.id] ?? all ?? (open || row.id === selected))
  const setEvery = (next: boolean) => {
    setAll(next)
    setOwn({})
  }

  return (
    <>
      <FilterBar>
        {children}
        <div className="ms-auto btn-group">
          <button type="button" className="btn btn-outline-secondary" onClick={() => setEvery(true)}>
            Expand all
          </button>
          <button type="button" className="btn btn-outline-secondary" onClick={() => setEvery(false)}>
            Collapse all
          </button>
        </div>
      </FilterBar>
      <div className={styles.body}>
        <div className={styles.cluster}>
          <div className={styles.scroll}>
            <Table className={styles.lines}>
              <thead>
                <tr>
                  <th>ID</th>
                  <th className={styles.kind}>Note</th>
                  <th className={styles.note}>Joined by</th>
                  <th className={styles.time}>Joined</th>
                  <th className={styles.count}>Statements</th>
                  <th className={styles.day}>Last seen</th>
                </tr>
              </thead>
              <tbody>
                {rows.map((row) => {
                  const depth = { '--depth': row.depth } as React.CSSProperties
                  if (row.again) {
                    return (
                      <tr key={`${row.id} ${row.decision?.id}`} className={styles.dimmed}>
                        <td>
                          <span className={styles.line} style={depth}>
                            <span className={styles.spacer} />
                            <a href={`#${encodeURIComponent(row.id)}`} className={`font-monospace link-secondary ${styles.name}`}>
                              {row.id}
                            </a>
                          </span>
                        </td>
                        <td>also here, listed above</td>
                        <td>{row.decision && <DecisionUser user={row.decision.user} />}</td>
                        <td>{row.decision && <DecisionTime at={row.decision.created_at} />}</td>
                        <td />
                        <td />
                      </tr>
                    )
                  }
                  const shown = isOpen(row)
                  return [
                    <tr
                      key={row.id}
                      id={row.id}
                      className={`${row.id === selected ? 'table-active' : ''} ${row.dimmed ? styles.dimmed : ''}`}
                    >
                      <td>
                        <span className={styles.line} style={depth}>
                          {opens(row) ? (
                            <button
                              type="button"
                              className={styles.opener}
                              aria-expanded={shown}
                              aria-label={`Statements of ${row.id}`}
                              onClick={() => setOwn({ ...own, [row.id]: !shown })}
                            >
                              {shown ? <ChevronDown aria-hidden="true" /> : <ChevronRight aria-hidden="true" />}
                            </button>
                          ) : (
                            <span className={styles.spacer} />
                          )}
                          <span className={`font-monospace ${styles.name} ${row.depth === 0 ? 'fw-semibold' : ''}`}>
                            <Hint text={row.id}>{row.id}</Hint>
                          </span>
                          <span className={styles.copy}>
                            <CopyId id={row.id} className={styles.opener} />
                          </span>
                        </span>
                      </td>
                      <td>
                        <span className="text-body-secondary">{row.note}</span>
                        {row.stale.length > 0 && <span className="text-warning fw-semibold">{row.note && ', '}stale</span>}
                      </td>
                      <td>{row.decision && <DecisionUser user={row.decision.user} />}</td>
                      <td>{row.decision && <DecisionTime at={row.decision.created_at} />}</td>
                      <td className={`font-monospace ${styles.count}`}>
                        {row.member.statements > 0
                          ? formatCount(row.member.statements)
                          : !isNkId(row.id) && <span className="text-body-tertiary">none</span>}
                      </td>
                      <td>{row.member.last_seen && <Stamp at={row.member.last_seen} />}</td>
                    </tr>,
                    shown && (
                      <tr key={`${row.id} statements`}>
                        <td colSpan={6} className={styles.nested}>
                          <div className={styles.inset} style={depth}>
                            {row.stale.length > 0 && (
                              <p className={`text-warning ${styles.stale}`}>
                                Stale: these statements were loaded as part of{' '}
                                <span className="font-monospace">{row.stale.join(', ')}</span>, before the decisions
                                that stand now.
                              </p>
                            )}
                            {row.statements.length > 0 && (
                              <StatementRows id={row.id} statements={row.statements} />
                            )}
                          </div>
                        </td>
                      </tr>
                    ),
                  ]
                })}
              </tbody>
            </Table>
            {rows.length === 0 && <EmptyState title="No statement matches these filters." />}
          </div>
        </div>
      </div>
    </>
  )
}
