'use server'

import { z } from 'zod'

import { createJob, revokeAccountSecret, rotateJobSecret, updateAccount } from '@/lib/core/accounts'
import { act } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'
import { ops } from '@/lib/core/operations'
import { AccountChangesBody, NewJobBody, parse } from '@/lib/core/schemas'

const Id = z.int({ error: 'Unknown id' })

export type SecretResult = { secret?: string; error?: string }

/** Create a job as an admin and hand its secret back to be shown once. */
export async function createJobAction(body: z.input<typeof NewJobBody>): Promise<SecretResult> {
  const { result, error } = await act(ops.createJob, () => createJob(getDb(), parse(NewJobBody, body)))
  return { secret: result?.secret, error }
}

/** Change an account's roles, or disable or enable it, as an admin. */
export async function updateAccountAction(
  id: number,
  changes: z.input<typeof AccountChangesBody>,
): Promise<{ error?: string }> {
  const { error } = await act(ops.updateAccount, () =>
    updateAccount(getDb(), parse(Id, id), parse(AccountChangesBody, changes)),
  )
  return { error }
}

/** Replace a job's secret as an admin and hand the new one back to be shown once. */
export async function rotateJobSecretAction(id: number): Promise<SecretResult> {
  const { result, error } = await act(ops.rotateJobSecret, () => rotateJobSecret(getDb(), parse(Id, id)))
  return { secret: result, error }
}

/** Take an account's secret away as an admin. */
export async function revokeSecretAction(id: number): Promise<{ error?: string }> {
  const { error } = await act(ops.revokeAccountSecret, () => revokeAccountSecret(getDb(), parse(Id, id)))
  return { error }
}
