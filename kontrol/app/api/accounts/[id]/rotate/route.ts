import { rotateJobSecret } from '@/lib/core/accounts'
import { endpoint, intParam } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'
import { ops } from '@/lib/core/operations'

export const dynamic = 'force-dynamic'

export const POST = endpoint(ops.rotateJobSecret, async (_account, _request, ctx: RouteContext<'/api/accounts/[id]/rotate'>) => {
  return Response.json({ secret: await rotateJobSecret(getDb(), intParam((await ctx.params).id, 'Account')) })
})
