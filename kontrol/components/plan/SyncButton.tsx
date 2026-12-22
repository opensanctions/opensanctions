'use client'

import { useActionState } from 'react'

import { syncAction } from '@/app/plan/actions'
import type { SyncState } from '@/app/plan/actions'
import Locked from '@/components/Locked'

/** Start a catalog and GitHub sync from the Sources toolbar, showing when the last one ran. */
export default function SyncButton({ lastSync, locked }: { lastSync: string | null; locked?: string }) {
  const [state, action, pending] = useActionState<SyncState>(syncAction, null)
  const result = state?.result
  const title = result
    ? `Synced ${result.datasets} datasets and ${result.issues} issues; ` +
      `created ${result.created.datasets + result.created.issues} sources`
    : lastSync
      ? `Last sync ${lastSync} UTC`
      : 'Never synced'
  return (
    <form action={action} className="d-flex align-items-center gap-2">
      {state?.error && <span className="text-danger small">{state.error}</span>}
      <Locked why={locked && `${locked} · ${title}`}>
        <button className="btn btn-outline-secondary" type="submit" disabled={pending} title={locked ? undefined : title}>
          {pending ? 'Syncing…' : 'Sync'}
        </button>
      </Locked>
    </form>
  )
}
