'use client'

import { useState, useTransition } from 'react'
import Modal from 'react-bootstrap/Modal'

import { mergeAction } from '@/app/plan/actions'

interface MergeSource {
  id: number
  name: string
  datasets: string[]
  issues: { number: number }[]
}

/** Offer to merge another source into this one, after a confirmation that says what will move. */
export default function MergeButton({ target, source }: { target: { id: number; name: string }; source: MergeSource }) {
  const [show, setShow] = useState(false)
  const [error, setError] = useState<string | null>(null)
  const [pending, startTransition] = useTransition()
  const close = () => {
    if (pending) return
    setShow(false)
    setError(null)
  }
  const merge = () =>
    startTransition(async () => {
      const result = await mergeAction(target.id, { sources: [source.id] })
      if (result.error) setError(result.error)
      else setShow(false)
    })
  const links = [
    source.datasets.length > 0 && `datasets (${source.datasets.join(', ')})`,
    source.issues.length > 0 && `issues (${source.issues.map((i) => `#${i.number}`).join(', ')})`,
  ].filter(Boolean)

  return (
    <>
      <button className="btn btn-outline-secondary btn-sm" type="button" onClick={() => setShow(true)}>
        Merge
      </button>
      <Modal show={show} onHide={close}>
        <Modal.Header closeButton>
          <Modal.Title as="h2">
            Merge “{source.name}” into “{target.name}”?
          </Modal.Title>
        </Modal.Header>
        <Modal.Body>
          <p>
            The {[...links, 'signals, aliases and territories'].join(', ')} of “{source.name}” move to “{target.name}”.
            Links to “{source.name}” keep working and lead to “{target.name}”.
          </p>
          <p className="mb-0">This can&apos;t be undone.</p>
          {error && <p className="text-danger mt-2 mb-0">{error}</p>}
        </Modal.Body>
        <Modal.Footer>
          <button className="btn btn-outline-secondary" type="button" onClick={close} disabled={pending}>
            Cancel
          </button>
          <button className="btn btn-primary" type="button" onClick={merge} disabled={pending}>
            {pending ? 'Merging…' : 'Merge'}
          </button>
        </Modal.Footer>
      </Modal>
    </>
  )
}
