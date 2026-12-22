import { rotateOwnSecret } from '@/lib/core/accounts'
import { endpoint } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'
import { ops } from '@/lib/core/operations'

export const dynamic = 'force-dynamic'

export const POST = endpoint(ops.rotateMySecret, async (account) => Response.json({ secret: await rotateOwnSecret(getDb(), account) }))
