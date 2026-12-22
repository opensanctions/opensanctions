import { describeMe } from '@/lib/core/accounts'
import { endpoint } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'
import { ops } from '@/lib/core/operations'

export const dynamic = 'force-dynamic'

export const GET = endpoint(ops.getMe, async (account) => Response.json(await describeMe(getDb(), account)))
