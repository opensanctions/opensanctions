'use client'

import { useState, useTransition } from 'react'
import { Dropdown, DropdownDivider, DropdownItem, DropdownMenu, DropdownToggle } from 'react-bootstrap'
import { Pencil, ThreeDots } from 'react-bootstrap-icons'

import { revokeSecretAction, rotateJobSecretAction, updateAccountAction } from '@/app/accounts/actions'
import RolesDialog from '@/components/accounts/RolesDialog'
import SecretDialog from '@/components/accounts/SecretDialog'
import ConfirmDialog from '@/components/ConfirmDialog'
import { actionsCell } from '@/components/DataTable'

export interface AccountRowData {
  id: number
  kind: 'user' | 'job'
  name: string
  roles: string[]
  disabled: boolean
  has_secret: boolean
}

type Open = 'roles' | 'secret' | 'disable' | null

/**
 * List one account for an admin, with what may be done to it: change its roles, from the roles themselves or the
 * row's menu, disable or enable it, and deal with its secret.
 *
 * A job's secret is replaced here and shown once; a user's can only be revoked, since only they may hold it.
 */
export default function AccountRow({
  account,
  you,
  seen,
  secret: secretState,
}: {
  account: AccountRowData
  you: boolean
  seen: React.ReactNode
  secret: string
}) {
  const [open, setOpen] = useState<Open>(null)
  const [secret, setSecret] = useState<string>()
  const [error, setError] = useState<string>()
  const [pending, startTransition] = useTransition()
  const show = (next: Open) => {
    setError(undefined)
    setOpen(next)
  }
  const close = () => {
    show(null)
    setSecret(undefined)
  }
  const run = (action: () => Promise<{ error?: string; secret?: string }>) =>
    startTransition(async () => {
      const outcome = await action()
      setError(outcome.error)
      if (outcome.secret) setSecret(outcome.secret)
      else if (!outcome.error) setOpen(null)
    })
  const job = account.kind === 'job'
  const secretAction = job ? 'Replace secret' : account.has_secret ? 'Revoke secret' : null

  return (
    <tr className={account.disabled ? 'opacity-50' : undefined}>
      <td>
        {account.name}
        {you && <span className="fw-normal text-body-secondary"> (you)</span>}
        {account.disabled && <span className="fw-normal text-body-secondary"> (disabled)</span>}
        {open === null && error && <div className="fw-normal text-danger text-wrap">{error}</div>}
      </td>
      <td className="text-body-secondary">{account.kind}</td>
      <td>
        <span className="font-monospace">{account.roles.join(', ')}</span>
        <button
          type="button"
          className="btn btn-sm btn-outline-secondary border-0 ms-1"
          aria-label={`Change roles of ${account.name}`}
          onClick={() => show('roles')}
        >
          <Pencil aria-hidden="true" />
        </button>
      </td>
      <td className="text-body-secondary">{seen}</td>
      <td className="text-body-secondary">{secretState}</td>
      <td className={actionsCell}>
        <Dropdown align="end">
          <DropdownToggle
            as="button"
            type="button"
            bsPrefix="btn"
            className="btn-sm btn-outline-secondary border-0"
            aria-label={`Actions for ${account.name}`}
          >
            <ThreeDots aria-hidden="true" />
          </DropdownToggle>
          <DropdownMenu>
            <DropdownItem as="button" onClick={() => show('roles')}>
              Change roles…
            </DropdownItem>
            {secretAction && (
              <DropdownItem as="button" onClick={() => show('secret')}>
                {secretAction}…
              </DropdownItem>
            )}
            <DropdownDivider />
            {account.disabled ? (
              <DropdownItem
                as="button"
                disabled={pending}
                onClick={() => run(() => updateAccountAction(account.id, { disabled: false }))}
              >
                Enable account
              </DropdownItem>
            ) : (
              <DropdownItem as="button" className="text-danger" onClick={() => show('disable')}>
                Disable account…
              </DropdownItem>
            )}
          </DropdownMenu>
        </Dropdown>

        {open === 'roles' && (
          <RolesDialog
            account={account}
            pending={pending}
            error={error}
            onSave={(roles) => run(() => updateAccountAction(account.id, { roles }))}
            onHide={close}
          />
        )}
        {open === 'disable' && (
          <ConfirmDialog
            title={`Disable ${account.name}?`}
            action="Disable account"
            pending={pending}
            error={error}
            onConfirm={() => run(() => updateAccountAction(account.id, { disabled: true }))}
            onHide={close}
          >
            The account can no longer {job ? 'use its secret' : 'sign in or use its secret'}. It can be enabled again,
            and keeps its roles and secret.
          </ConfirmDialog>
        )}
        {open === 'secret' && secret && <SecretDialog name={account.name} secret={secret} onDone={close} />}
        {open === 'secret' && !secret && secretAction && (
          <ConfirmDialog
            title={`${secretAction} of ${account.name}?`}
            action={secretAction}
            pending={pending}
            error={error}
            onConfirm={() => run(() => (job ? rotateJobSecretAction(account.id) : revokeSecretAction(account.id)))}
            onHide={close}
          >
            {job
              ? 'The job stops working until it is given the new secret, which is shown once.'
              : 'Scripts that use this secret stop working. Signing in is not affected, and they can make a new secret on their Account page.'}
          </ConfirmDialog>
        )}
      </td>
    </tr>
  )
}
