import { revokeAccountSecret } from '@/lib/core/accounts'
import { endpoint, intParam } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'
import { ops } from '@/lib/core/operations'

export const dynamic = 'force-dynamic'

export const DELETE = endpoint(ops.revokeAccountSecret, async (_account, _request, ctx: RouteContext<'/api/accounts/[id]/secret'>) => {
  return Response.json(await revokeAccountSecret(getDb(), intParam((await ctx.params).id, 'Account')))
})
