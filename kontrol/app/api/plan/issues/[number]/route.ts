import { endpoint, intParam } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'
import { getIssue } from '@/lib/plan/links'
import { ops } from '@/lib/plan/openapi'

export const dynamic = 'force-dynamic'

export const GET = endpoint(ops.getIssue, async (_account, _request, ctx: RouteContext<'/api/plan/issues/[number]'>) => {
  const number = intParam((await ctx.params).number, 'Issue')
  return Response.json(await getIssue(getDb(), number))
})
