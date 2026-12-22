import { endpoint, intParam } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'
import { getIssue } from '@/lib/plan/links'

export const dynamic = 'force-dynamic'

export const GET = endpoint('plan:read', async (_user, _request, ctx: RouteContext<'/api/plan/issues/[number]'>) => {
  const number = intParam((await ctx.params).number, 'Issue')
  return Response.json(await getIssue(getDb(), number))
})
