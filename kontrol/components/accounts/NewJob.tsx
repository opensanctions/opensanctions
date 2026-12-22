'use client'

import { useState, useTransition } from 'react'
import { Alert, Button, ModalBody, ModalFooter } from 'react-bootstrap'

import { createJobAction } from '@/app/accounts/actions'
import RoleFields from '@/components/accounts/RoleFields'
import SecretDialog from '@/components/accounts/SecretDialog'
import Dialog from '@/components/Dialog'

/** Create a job account from the Accounts toolbar, then show its secret once. */
export default function NewJob() {
  const [open, setOpen] = useState(false)
  const [name, setName] = useState('')
  const [roles, setRoles] = useState(['viewer'])
  const [error, setError] = useState<string>()
  const [secret, setSecret] = useState<string>()
  const [pending, startTransition] = useTransition()
  const close = () => {
    setOpen(false)
    setName('')
    setRoles(['viewer'])
    setError(undefined)
    setSecret(undefined)
  }
  const create = (event: React.FormEvent) => {
    event.preventDefault()
    startTransition(async () => {
      const outcome = await createJobAction({ name, roles })
      setError(outcome.error)
      setSecret(outcome.secret)
    })
  }

  return (
    <>
      <Button variant="primary" onClick={() => setOpen(true)}>
        New job
      </Button>
      {open && secret && <SecretDialog name={name} secret={secret} onDone={close} />}
      {open && !secret && (
        <Dialog title="New job" size="lg" onHide={close}>
          <form onSubmit={create}>
            <ModalBody className="p-0">
              <div className="p-3 border-bottom">
                <label className="form-label" htmlFor="job-name">
                  Name
                </label>
                <input
                  id="job-name"
                  className="form-control font-monospace"
                  value={name}
                  onChange={(event) => setName(event.target.value)}
                  placeholder="e.g. issue-triage"
                  autoComplete="off"
                  data-1p-ignore
                  data-lpignore="true"
                  data-autofocus
                />
                <div className="form-text">Shown as the author of what the job changes. Not an email address.</div>
              </div>
              <RoleFields kind="job" value={roles} onChange={setRoles} />
              {error && (
                <Alert variant="danger" className="m-3">
                  {error}
                </Alert>
              )}
            </ModalBody>
            <ModalFooter>
              <Button variant="outline-secondary" onClick={close} disabled={pending}>
                Cancel
              </Button>
              <Button variant="primary" type="submit" disabled={pending || !name.trim() || roles.length === 0}>
                {pending ? 'Creating…' : 'Create job'}
              </Button>
            </ModalFooter>
          </form>
        </Dialog>
      )}
    </>
  )
}
