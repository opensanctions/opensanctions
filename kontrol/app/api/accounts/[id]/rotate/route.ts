import { rotateJobSecret } from '@/lib/core/accounts'
import { endpoint, intParam } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'

export const dynamic = 'force-dynamic'

export const POST = endpoint('account:write', async (_account, _request, ctx: RouteContext<'/api/accounts/[id]/rotate'>) => {
  return Response.json({ secret: await rotateJobSecret(getDb(), intParam((await ctx.params).id, 'Account')) })
})
