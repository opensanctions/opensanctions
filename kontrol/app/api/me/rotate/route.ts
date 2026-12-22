import { rotateSecret } from '@/lib/core/accounts'
import { endpoint } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'

export const dynamic = 'force-dynamic'

export const POST = endpoint(async (account) => Response.json({ secret: await rotateSecret(getDb(), account.id) }))
