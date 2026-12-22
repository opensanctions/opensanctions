'use client'

import { Alert, Button, ModalBody, ModalFooter } from 'react-bootstrap'

import Dialog from '@/components/Dialog'

/** Ask before a change that cuts an account off, naming the change on the button that makes it. */
export default function ConfirmDialog({
  title,
  action,
  pending,
  error,
  onConfirm,
  onHide,
  children,
}: React.PropsWithChildren<{
  title: string
  action: string
  pending: boolean
  error?: string
  onConfirm: () => void
  onHide: () => void
}>) {
  return (
    <Dialog title={title} onHide={onHide}>
      <ModalBody className="d-flex flex-column gap-3">
        <p className="m-0">{children}</p>
        {error && <Alert variant="danger">{error}</Alert>}
      </ModalBody>
      <ModalFooter>
        <Button variant="outline-secondary" onClick={onHide} disabled={pending}>
          Cancel
        </Button>
        <Button variant="danger" onClick={onConfirm} disabled={pending} data-autofocus>
          {action}
        </Button>
      </ModalFooter>
    </Dialog>
  )
}
