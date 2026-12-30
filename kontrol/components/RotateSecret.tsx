'use client'

import { useActionState } from 'react'

import { rotateSecretAction } from '@/app/account/actions'
import type { RotateState } from '@/app/account/actions'
import CopyField from '@/components/CopyField'

/** Make a new API secret for the signed-in account and show it this once; the secret is not readable later. */
export default function RotateSecret({ hasSecret }: { hasSecret: boolean }) {
  const [state, action, pending] = useActionState<RotateState>(rotateSecretAction, null)
  if (state?.secret) {
    return (
      <>
        <CopyField label="New API secret" value={state.secret} />
        <div className="text-danger small">Copy it now. It is not shown again, and the previous secret no longer works.</div>
      </>
    )
  }
  return (
    <form action={action} className="d-flex align-items-center gap-2">
      <button className="btn btn-outline-secondary" type="submit" disabled={pending}>
        {pending ? 'Working…' : hasSecret ? 'Replace secret' : 'Create secret'}
      </button>
      <span className="small">{hasSecret ? 'You have a secret. Replacing it retires the current one.' : 'You have no secret yet.'}</span>
      {state?.error && <span className="text-danger small">{state.error}</span>}
    </form>
  )
}
