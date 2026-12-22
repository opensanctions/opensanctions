'use client'

import { useEffect, useEffectEvent, useRef, useState } from 'react'
import { Table } from 'react-bootstrap'
import { CheckSquareFill, DashSquare, Square } from 'react-bootstrap-icons'

import { updatePositionAction } from '@/app/positions/actions'
import Hint from '@/components/Hint'
import { formatDay, formatTime } from '@/lib/core/format'
import { pepWord, positionLinks } from '@/lib/positions/display'
import type { Position, PositionChanges } from '@/lib/positions/schemas'
import { TOPICS, applyChanges } from '@/lib/positions/topics'
import type { Topic } from '@/lib/positions/topics'
import styles from '@/styles/positions/Positions.module.scss'

const BY_KEY = new Map<string, (typeof TOPICS)[number]>(TOPICS.map((topic) => [topic.key.toLowerCase(), topic]))
const GROUP_STARTS: string[] = [TOPICS[0].code, TOPICS.find((topic) => topic.kind === 'role')!.code]

function Field({ name, children }: React.PropsWithChildren<{ name: string }>) {
  return (
    <div className={styles.field}>
      <span className={styles.fieldName}>{name}</span>
      {children}
    </div>
  )
}

/**
 * Categorise a page of positions by keyboard or mouse: decide whether each is a PEP and toggle its scope and roles.
 *
 * A change shows at once and is saved behind it, one at a time per row; a save that fails puts the row back to
 * what the server holds and says why. Rows stay where they are, also when a change takes them out of the filter.
 * `locked` says why the account may not change anything; it can still move through the rows.
 */
export default function PositionsTable({
  positions,
  territories,
  locked,
  children,
}: React.PropsWithChildren<{
  positions: Position[]
  /** Each position's territory as one phrase, by entity id. */
  territories: Record<string, string>
  locked?: string
}>) {
  const [rows, setRows] = useState(() => new Map(positions.map((position) => [position.entity_id, position])))
  const [selectedId, setSelectedId] = useState<string | null>(positions[0]?.entity_id ?? null)
  const [failure, setFailure] = useState<{ id: string; text: string } | null>(null)
  // What the server last said of each row, the saves still to run for it, and how many.
  const saved = useRef(new Map(positions.map((position) => [position.entity_id, position])))
  const queues = useRef(new Map<string, Promise<void>>())
  const pending = useRef(new Map<string, number>())
  const rowRefs = useRef(new Map<string, HTMLTableRowElement>())

  const change = (id: string, changes: PositionChanges) => {
    const row = rows.get(id)
    if (locked || !row) return
    setSelectedId(id)
    setFailure((failed) => (failed?.id === id ? null : failed))
    setRows((current) => new Map(current).set(id, { ...row, ...applyChanges(row, changes) }))
    pending.current.set(id, (pending.current.get(id) ?? 0) + 1)
    const save = async () => {
      const result = await updatePositionAction(id, changes).catch((error: unknown) => ({
        position: undefined,
        error: error instanceof Error ? error.message : 'The change could not be sent',
      }))
      if (result.position) saved.current.set(id, result.position)
      else setFailure({ id, text: result.error ?? 'The change was not saved' })
      const left = (pending.current.get(id) ?? 1) - 1
      pending.current.set(id, left)
      if (left === 0) setRows((current) => new Map(current).set(id, saved.current.get(id)!))
    }
    queues.current.set(id, (queues.current.get(id) ?? Promise.resolve()).then(save))
  }

  const toggle = (id: string, topic: Topic) => {
    const row = rows.get(id)
    if (row) change(id, row.topics.includes(topic) ? { remove: [topic] } : { add: [topic] })
  }

  const move = (step: number) => {
    const at = positions.findIndex((position) => position.entity_id === selectedId)
    const next = positions[Math.max(0, Math.min(positions.length - 1, at + step))]
    if (!next) return
    setSelectedId(next.entity_id)
    rowRefs.current.get(next.entity_id)?.scrollIntoView?.({ block: 'nearest' })
  }

  const onKey = useEffectEvent((event: KeyboardEvent) => {
    if (event.metaKey || event.ctrlKey || event.altKey) return
    const target = event.target instanceof Element ? event.target : null
    if (target?.closest('input, textarea, select, [role="dialog"], [role="menu"]')) return
    const key = event.key.toLowerCase()
    const row = selectedId === null ? undefined : rows.get(selectedId)
    if (key === 'j' || key === 'arrowdown') move(1)
    else if (key === 'k' || key === 'arrowup') move(-1)
    else if (key === '/') document.querySelector<HTMLInputElement>('input[type="search"]')?.focus()
    else if (!row) return
    else if (key === 'enter') {
      // On a button or link, Enter is that control's own.
      if (target?.closest('button, a')) return
      window.open(positionLinks(row.entity_id).main, '_blank', 'noopener')
    } else if (key === 'x') change(row.entity_id, { is_pep: !row.is_pep })
    else if (key === 'u') change(row.entity_id, { is_pep: null })
    else if (BY_KEY.has(key)) toggle(row.entity_id, BY_KEY.get(key)!.code)
    else return
    event.preventDefault()
  })
  useEffect(() => {
    const listener = (event: KeyboardEvent) => onKey(event)
    window.addEventListener('keydown', listener)
    return () => window.removeEventListener('keydown', listener)
  }, [])

  const selected = selectedId === null ? undefined : rows.get(selectedId)
  const links = selected && positionLinks(selected.entity_id)

  return (
    <>
      <div className={styles.scroll}>
        <Table hover className={styles.table}>
          <thead>
            <tr>
              <th>Position</th>
              <th className={styles.territory}>Territory</th>
              <th className={styles.dataset}>Dataset</th>
              <th className={`${styles.pepColumn} ${styles.group}`}>
                <span className={styles.groupName}>Is a PEP</span>
                <Hint text="X switches yes and no, U sets pending">
                  <kbd>X</kbd> <kbd>U</kbd>
                </Hint>
              </th>
              {TOPICS.map((topic) => (
                <th
                  key={topic.code}
                  className={`${styles.topic} ${GROUP_STARTS.includes(topic.code) ? styles.group : ''}`}
                >
                  <span className={styles.groupName}>
                    {GROUP_STARTS.includes(topic.code) && (topic.kind === 'scope' ? 'Scope' : 'Role')}
                  </span>
                  <Hint text={topic.label}>
                    <kbd>{topic.key}</kbd>
                  </Hint>
                </th>
              ))}
              <th className={`${styles.date} ${styles.group}`} aria-sort="descending">
                First seen
              </th>
              <th className={styles.date}>Modified</th>
            </tr>
          </thead>
          <tbody>
            {positions.map(({ entity_id: id }) => {
              const row = rows.get(id)!
              const isSelected = id === selectedId
              const Box = row.is_pep === null ? DashSquare : row.is_pep ? CheckSquareFill : Square
              return (
                <tr
                  key={id}
                  ref={(element) => {
                    if (element) rowRefs.current.set(id, element)
                    else rowRefs.current.delete(id)
                  }}
                  aria-selected={isSelected}
                  className={isSelected ? 'table-active' : undefined}
                  onClick={() => setSelectedId(id)}
                >
                  <td className={styles.name}>
                    <a href={positionLinks(id).main} target="_blank" rel="noopener">
                      {row.caption}
                    </a>
                  </td>
                  <td className={styles.clip}>{territories[id]}</td>
                  <td className={`${styles.clip} font-monospace text-body-secondary`}>{row.dataset}</td>
                  <td className={styles.group}>
                    <button
                      type="button"
                      role="checkbox"
                      className={styles.pep}
                      aria-checked={row.is_pep === null ? 'mixed' : row.is_pep}
                      aria-label={`${row.caption} is a PEP: ${pepWord(row.is_pep)}`}
                      disabled={!!locked}
                      onClick={() => change(id, { is_pep: row.is_pep === null ? true : row.is_pep ? false : null })}
                    >
                      <Box aria-hidden="true" />
                      {row.is_pep === null ? 'Pending' : 'PEP'}
                    </button>
                  </td>
                  {TOPICS.map((topic) => (
                    <td
                      key={topic.code}
                      className={`${styles.topic} ${GROUP_STARTS.includes(topic.code) ? styles.group : ''}`}
                    >
                      <button
                        type="button"
                        className={styles.toggle}
                        aria-pressed={row.topics.includes(topic.code)}
                        aria-label={`${row.caption}: ${topic.label}`}
                        disabled={!!locked}
                        onClick={() => toggle(id, topic.code)}
                      >
                        {topic.short}
                      </button>
                    </td>
                  ))}
                  <td className={`${styles.group} font-monospace text-body-secondary`}>{formatDay(row.created_at)}</td>
                  <td className="font-monospace text-body-secondary">
                    {row.modified_at && formatDay(row.modified_at)}
                  </td>
                </tr>
              )
            })}
          </tbody>
        </Table>
        {children}
      </div>
      {selected && links && (
        <div className={styles.selected} aria-label="Selected position">
          <div className={styles.caption}>
            {selected.caption}
            {failure && (
              <div role="alert" className="small text-danger">
                Not saved{failure.id === selected.entity_id ? '' : ` for ${rows.get(failure.id)?.caption}`}:{' '}
                {failure.text}
              </div>
            )}
            {locked && <div className="small fw-normal text-body-secondary">{locked} to change positions</div>}
          </div>
          <Field name="Entity ID">
            <span className="font-monospace">{selected.entity_id}</span>
          </Field>
          <Field name="First seen">
            <span className="font-monospace">{formatTime(selected.created_at)}</span>
          </Field>
          <Field name="Last seen">
            <span className="font-monospace">{selected.last_seen ? formatTime(selected.last_seen) : 'Never'}</span>
          </Field>
          <Field name="Modified">
            <span>
              {selected.modified_at
                ? `${formatTime(selected.modified_at)} by ${selected.modified_by?.replace(/@.*$/, '') ?? 'unknown'}`
                : 'Not yet'}
            </span>
          </Field>
          <div className="d-flex gap-2">
            {links.wikidata && (
              <a className="btn btn-sm btn-outline-secondary" href={links.wikidata} target="_blank" rel="noopener">
                Wikidata <kbd>↵</kbd>
              </a>
            )}
            <a className="btn btn-sm btn-outline-secondary" href={links.opensanctions} target="_blank" rel="noopener">
              OpenSanctions {!links.wikidata && <kbd>↵</kbd>}
            </a>
          </div>
        </div>
      )}
    </>
  )
}
