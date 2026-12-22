import { describeMe } from '@/lib/core/accounts'
import { endpoint } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'

export const dynamic = 'force-dynamic'

export const GET = endpoint('any', async (account) => Response.json(await describeMe(getDb(), account)))
