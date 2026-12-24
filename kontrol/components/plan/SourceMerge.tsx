'use client'

import { useState, useTransition } from 'react'
import { Alert, Button, ModalBody, ModalFooter } from 'react-bootstrap'

import { mergeAction } from '@/app/plan/actions'
import Dialog from '@/components/Dialog'
import Locked from '@/components/Locked'

interface MergeSource {
  id: number
  name: string
  datasets: string[]
  issues: { number: number }[]
}

/** Offer to merge another source into this one, after a confirmation that says what will move. */
export default function SourceMerge({
  target,
  source,
  locked,
}: {
  target: { id: number; name: string }
  source: MergeSource
  locked?: string
}) {
  const [open, setOpen] = useState(false)
  const [error, setError] = useState<string>()
  const [pending, startTransition] = useTransition()
  const close = () => {
    if (pending) return
    setOpen(false)
    setError(undefined)
  }
  const merge = () =>
    startTransition(async () => {
      const result = await mergeAction(target.id, { sources: [source.id] })
      if (result.error) setError(result.error)
      else setOpen(false)
    })
  const links = [
    source.datasets.length > 0 && `datasets (${source.datasets.join(', ')})`,
    source.issues.length > 0 && `issues (${source.issues.map((i) => `#${i.number}`).join(', ')})`,
  ].filter(Boolean)

  return (
    <>
      <Locked why={locked}>
        <Button variant="outline-secondary" size="sm" onClick={() => setOpen(true)}>
          Merge
        </Button>
      </Locked>
      {open && (
        <Dialog title={`Merge “${source.name}” into “${target.name}”?`} onHide={close}>
          <ModalBody className="d-flex flex-column gap-3">
            <p className="m-0">
              The {[...links, 'signals, aliases and territories'].join(', ')} of “{source.name}” move to “{target.name}”.
              Links to “{source.name}” keep working and lead to “{target.name}”.
            </p>
            <p className="m-0">This can&apos;t be undone.</p>
            {error && <Alert variant="danger">{error}</Alert>}
          </ModalBody>
          <ModalFooter>
            <Button variant="outline-secondary" onClick={close} disabled={pending}>
              Cancel
            </Button>
            <Button variant="primary" onClick={merge} disabled={pending} data-autofocus>
              {pending ? 'Merging…' : 'Merge'}
            </Button>
          </ModalFooter>
        </Dialog>
      )}
    </>
  )
}
