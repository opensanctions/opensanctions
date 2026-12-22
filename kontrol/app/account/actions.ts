'use server'

import { rotateOwnSecret } from '@/lib/core/accounts'
import { act } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'
import { ops } from '@/lib/core/operations'

export type RotateState = { secret?: string; error?: string } | null

/** Give the signed-in account a new API secret and hand it back to be shown once. */
export async function rotateSecretAction(): Promise<RotateState> {
  const { result, error } = await act(ops.rotateMySecret, (account) => rotateOwnSecret(getDb(), account))
  return { secret: result, error }
}
