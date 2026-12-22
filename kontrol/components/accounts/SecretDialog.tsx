'use client'

import { Button, ModalBody, ModalFooter } from 'react-bootstrap'

import CopyField from '@/components/CopyField'
import Dialog from '@/components/Dialog'

/** Show a secret that was just made, this once; it closes only by its own button so it is not lost to a stray click. */
export default function SecretDialog({ name, secret, onDone }: { name: string; secret: string; onDone: () => void }) {
  return (
    <Dialog title="API secret" subject={name} locked onHide={onDone}>
      <ModalBody className="d-flex flex-column gap-3">
        <CopyField label="New API secret" value={secret} />
        <div className="text-danger small">Copy it now. It is not shown again, and any previous secret no longer works.</div>
      </ModalBody>
      <ModalFooter>
        <Button variant="primary" onClick={onDone} data-autofocus>
          Done
        </Button>
      </ModalFooter>
    </Dialog>
  )
}
