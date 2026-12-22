'use client'

import { useState, useTransition } from 'react'
import { Alert, Button, ModalBody, ModalFooter } from 'react-bootstrap'

import { revokeSecretAction, rotateJobSecretAction, updateAccountAction } from '@/app/accounts/actions'
import RoleFields from '@/components/accounts/RoleFields'
import SecretDialog from '@/components/accounts/SecretDialog'
import Dialog from '@/components/Dialog'

export interface AccountRow {
  id: number
  kind: 'user' | 'job'
  name: string
  roles: string[]
  disabled: boolean
  has_secret: boolean
}

type Open = 'roles' | 'rotate' | 'revoke' | null

/**
 * Offer what an admin may do to one account: change its roles, disable or enable it, and deal with its secret.
 *
 * A job's secret is replaced here and shown once; a user's can only be revoked, since only they may hold it.
 */
export default function AccountActions({ account }: { account: AccountRow }) {
  const [open, setOpen] = useState<Open>(null)
  const [roles, setRoles] = useState(account.roles)
  const [secret, setSecret] = useState<string>()
  const [error, setError] = useState<string>()
  const [pending, startTransition] = useTransition()
  const close = () => {
    setOpen(null)
    setSecret(undefined)
    setError(undefined)
  }
  const run = (action: () => Promise<{ error?: string; secret?: string }>) =>
    startTransition(async () => {
      const outcome = await action()
      setError(outcome.error)
      if (outcome.secret) setSecret(outcome.secret)
      else if (!outcome.error) setOpen(null)
    })
  const problem = error && <Alert variant="danger">{error}</Alert>
  const cancel = (
    <Button variant="outline-secondary" onClick={close} disabled={pending}>
      Cancel
    </Button>
  )

  return (
    <div className="d-flex align-items-center justify-content-end gap-1">
      {open === null && error && <span className="text-danger small text-wrap">{error}</span>}
      <Button
        size="sm"
        variant="outline-secondary"
        onClick={() => {
          setRoles(account.roles)
          setOpen('roles')
        }}
      >
        Roles
      </Button>
      {account.kind === 'job' && (
        <Button size="sm" variant="outline-secondary" onClick={() => setOpen('rotate')}>
          Replace secret
        </Button>
      )}
      {account.kind === 'user' && account.has_secret && (
        <Button size="sm" variant="outline-secondary" onClick={() => setOpen('revoke')}>
          Revoke secret
        </Button>
      )}
      <Button
        size="sm"
        variant="outline-secondary"
        disabled={pending}
        onClick={() => run(() => updateAccountAction(account.id, { disabled: !account.disabled }))}
      >
        {account.disabled ? 'Enable' : 'Disable'}
      </Button>

      {open === 'roles' && (
        <Dialog title="Roles" subject={account.name} onHide={close}>
          <ModalBody className="d-flex flex-column gap-3">
            <RoleFields kind={account.kind} value={roles} onChange={setRoles} />
            {problem}
          </ModalBody>
          <ModalFooter>
            {cancel}
            <Button
              variant="primary"
              disabled={pending || roles.length === 0}
              onClick={() => run(() => updateAccountAction(account.id, { roles }))}
            >
              Save roles
            </Button>
          </ModalFooter>
        </Dialog>
      )}
      {open === 'rotate' && secret && <SecretDialog name={account.name} secret={secret} onDone={close} />}
      {open === 'rotate' && !secret && (
        <Dialog title="Replace secret?" subject={account.name} onHide={close}>
          <ModalBody className="d-flex flex-column gap-3">
            <p className="m-0">
              The job gets a new secret, shown once. Its current secret stops working at once, so whatever runs as{' '}
              {account.name} fails until it is given the new one.
            </p>
            {problem}
          </ModalBody>
          <ModalFooter>
            {cancel}
            <Button variant="primary" disabled={pending} onClick={() => run(() => rotateJobSecretAction(account.id))}>
              Replace secret
            </Button>
          </ModalFooter>
        </Dialog>
      )}
      {open === 'revoke' && (
        <Dialog title="Revoke secret?" subject={account.name} onHide={close}>
          <ModalBody className="d-flex flex-column gap-3">
            <p className="m-0">
              Scripts and agents acting as {account.name} stop working. They can make a new secret on their Account
              page; nobody else can make one for them.
            </p>
            {problem}
          </ModalBody>
          <ModalFooter>
            {cancel}
            <Button variant="danger" disabled={pending} onClick={() => run(() => revokeSecretAction(account.id))}>
              Revoke secret
            </Button>
          </ModalFooter>
        </Dialog>
      )}
    </div>
  )
}
