import { revokeSecret } from '@/lib/core/accounts'
import { endpoint, intParam } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'

export const dynamic = 'force-dynamic'

export const DELETE = endpoint('account:write', async (_account, _request, ctx: RouteContext<'/api/accounts/[id]/secret'>) => {
  return Response.json(await revokeSecret(getDb(), intParam((await ctx.params).id, 'Account')))
})
