'use client'

import { useState } from 'react'
import { Alert, Button, ModalBody, ModalFooter } from 'react-bootstrap'

import RoleFields from '@/components/accounts/RoleFields'
import Dialog from '@/components/Dialog'
import { ROLE_NAMES } from '@/lib/core/authz'

/**
 * Change the roles of one account, saying what the change adds and removes before it is saved.
 *
 * Saving is offered only once the roles differ from the ones the account holds.
 */
export default function RolesDialog({
  account,
  pending,
  error,
  onSave,
  onHide,
}: {
  account: { name: string; kind: 'user' | 'job'; roles: string[] }
  pending: boolean
  error?: string
  onSave: (roles: string[]) => void
  onHide: () => void
}) {
  const [draft, setDraft] = useState(account.roles)
  const adds = ROLE_NAMES.filter((role) => draft.includes(role) && !account.roles.includes(role))
  const removes = account.roles.filter((role) => !draft.includes(role))
  const same = adds.length === 0 && removes.length === 0
  const change = same
    ? 'No changes'
    : [adds.length > 0 && `Adds ${adds.join(', ')}`, removes.length > 0 && `Removes ${removes.join(', ')}`]
        .filter(Boolean)
        .join('. ')

  return (
    <Dialog title={`Roles for ${account.name}`} size="lg" onHide={onHide}>
      <ModalBody className="p-0">
        <RoleFields kind={account.kind} value={draft} onChange={setDraft} />
        {error && (
          <Alert variant="danger" className="m-3">
            {error}
          </Alert>
        )}
      </ModalBody>
      <ModalFooter>
        <span className="me-auto text-body-secondary" role="status">
          {draft.length === 0 ? 'An account needs at least one role' : change}
        </span>
        <Button variant="outline-secondary" onClick={onHide} disabled={pending}>
          Cancel
        </Button>
        <Button
          variant={same ? 'outline-secondary' : 'primary'}
          disabled={same || pending || draft.length === 0}
          onClick={() => onSave(ROLE_NAMES.filter((role) => draft.includes(role)))}
        >
          Save roles
        </Button>
      </ModalFooter>
    </Dialog>
  )
}
