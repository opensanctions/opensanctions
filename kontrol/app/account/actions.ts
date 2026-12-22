'use server'

import { rotateSecret } from '@/lib/core/accounts'
import { act } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'

export type RotateState = { secret?: string; error?: string } | null

/** Give the signed-in account a new API secret and hand it back to be shown once. */
export async function rotateSecretAction(): Promise<RotateState> {
  const { result, error } = await act((account) => rotateSecret(getDb(), account.id))
  return { secret: result, error }
}
