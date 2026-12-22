import { rotateOwnSecret } from '@/lib/core/accounts'
import { endpoint } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'

export const dynamic = 'force-dynamic'

export const POST = endpoint('any', async (account) => Response.json({ secret: await rotateOwnSecret(getDb(), account) }))
