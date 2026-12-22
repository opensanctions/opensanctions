'use client'

import { useRef, useState, useTransition } from 'react'
import OverlayTrigger from 'react-bootstrap/OverlayTrigger'
import Tooltip from 'react-bootstrap/Tooltip'

import Icon from './Icon'
import { updateSignalAction } from '@/app/plan/actions'
import { hostname, linkLabel } from '@/lib/core/format'
import styles from '@/styles/SignalNote.module.scss'

const LINK_PLACEHOLDER = 'HubSpot ticket or conversation, Slack thread'

function isClipped(element: HTMLElement | null): boolean {
  return element !== null && element.scrollWidth > element.clientWidth
}

/** Show a signal's note with a link to where the request was made, and edit both in place. */
export default function SignalNote({ id, note, url }: { id: number; note: string | null; url: string | null }) {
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
          url && <span className={styles.host}>{hostname(url)}</span>
        )}
        {url && (
          <a
            className={styles.link}
            href={url}
            target="_blank"
            rel="noopener"
            aria-label={linkLabel(url)}
            title={linkLabel(url)}
          >
            <Icon name="link" className={styles.icon} />
          </a>
        )}
        <button
          type="button"
          className={`btn btn-sm ${styles.edit}`}
          aria-label="Edit note and link"
          title="Edit note and link"
          onClick={() => {
            setDraftNote(note ?? '')
            setDraftUrl(url ?? '')
            setError(undefined)
            setEditing(true)
          }}
        >
          <Icon name="pencil" className={styles.icon} />
        </button>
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
    <form className={styles.form} onSubmit={save}>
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
      <div className={styles.actions}>
        <button className="btn btn-sm btn-primary" type="submit" disabled={pending}>
          Save
        </button>
        <button className="btn btn-sm" type="button" disabled={pending} onClick={() => setEditing(false)}>
          Cancel
        </button>
        {error && <span className="text-danger">{error}</span>}
      </div>
    </form>
  )
}
