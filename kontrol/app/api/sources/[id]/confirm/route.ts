import { endpoint, intParam } from '@/lib/api'
import { getDb } from '@/lib/db'
import { confirmSource } from '@/lib/merge'

export const dynamic = 'force-dynamic'

export const POST = endpoint(async (user, _request, ctx: RouteContext<'/api/sources/[id]/confirm'>) => {
  const id = intParam((await ctx.params).id, 'Source')
  return Response.json(await confirmSource(getDb(), id, user))
})
