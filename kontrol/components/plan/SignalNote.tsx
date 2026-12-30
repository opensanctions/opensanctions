'use client'

import { useRef, useState, useTransition } from 'react'
import OverlayTrigger from 'react-bootstrap/OverlayTrigger'
import Tooltip from 'react-bootstrap/Tooltip'
import { Link45deg, Pencil } from 'react-bootstrap-icons'

import { updateSignalAction } from '@/app/plan/actions'
import Locked from '@/components/Locked'
import { hostname, linkLabel } from '@/lib/core/format'
import styles from '@/styles/plan/SignalNote.module.scss'

const LINK_PLACEHOLDER = 'HubSpot ticket or conversation, Slack thread'

function isClipped(element: HTMLElement | null): boolean {
  return element !== null && element.scrollWidth > element.clientWidth
}

/** Show a signal's note with a link to where the request was made, and edit both in place. */
export default function SignalNote({
  id,
  note,
  url,
  locked,
}: {
  id: number
  note: string | null
  url: string | null
  locked?: string
}) {
  const [editing, setEditing] = useState(false)
  const [draftNote, setDraftNote] = useState(note ?? '')
  const [draftUrl, setDraftUrl] = useState(url ?? '')
  const [error, setError] = useState<string>()
  const [pending, startTransition] = useTransition()
  const [showFull, setShowFull] = useState(false)
  const noteRef = useRef<HTMLSpanElement>(null)

  if (!editing) {
    return (
      <div className={styles.cell}>
        {note ? (
          <OverlayTrigger
            placement="top"
            show={showFull}
            onToggle={(next) => setShowFull(next && isClipped(noteRef.current))}
            overlay={<Tooltip className={styles.tooltip}>{note}</Tooltip>}
          >
            <span ref={noteRef} className={styles.note}>
              {note}
            </span>
          </OverlayTrigger>
        ) : (
          url && <span className="text-body-tertiary">{hostname(url)}</span>
        )}
        {url && (
          <a
            className="ms-1 flex-shrink-0 link-secondary"
            href={url}
            target="_blank"
            rel="noopener"
            aria-label={linkLabel(url)}
            title={linkLabel(url)}
          >
            <Link45deg aria-hidden="true" />
          </a>
        )}
        <Locked why={locked}>
          <button
            type="button"
            className="btn btn-sm btn-outline-secondary border-0 ms-1 flex-shrink-0"
            aria-label="Edit note and link"
            title={locked ? undefined : 'Edit note and link'}
            onClick={() => {
              setDraftNote(note ?? '')
              setDraftUrl(url ?? '')
              setError(undefined)
              setEditing(true)
            }}
          >
            <Pencil aria-hidden="true" />
          </button>
        </Locked>
      </div>
    )
  }

  const save = (event: React.FormEvent) => {
    event.preventDefault()
    startTransition(async () => {
      const outcome = await updateSignalAction(id, { note: draftNote, url: draftUrl.trim() || null })
      setError(outcome.error)
      if (!outcome.error) setEditing(false)
    })
  }

  return (
    <form className="d-flex flex-column gap-1" onSubmit={save}>
      <textarea
        className="form-control form-control-sm"
        aria-label="Note"
        value={draftNote}
        onChange={(event) => setDraftNote(event.target.value)}
        placeholder="What they asked for, and where"
        autoFocus
      />
      <input
        className="form-control form-control-sm"
        aria-label="Link"
        type="url"
        inputMode="url"
        value={draftUrl}
        onChange={(event) => setDraftUrl(event.target.value)}
        placeholder={LINK_PLACEHOLDER}
      />
      <div className="d-flex align-items-center gap-2">
        <button className="btn btn-sm btn-primary" type="submit" disabled={pending}>
          Save
        </button>
        <button className="btn btn-sm btn-outline-secondary" type="button" disabled={pending} onClick={() => setEditing(false)}>
          Cancel
        </button>
        {error && <span className="text-danger">{error}</span>}
      </div>
    </form>
  )
}
