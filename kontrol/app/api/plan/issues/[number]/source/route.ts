import { endpoint, intParam } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'
import { setIssueSource } from '@/lib/plan/links'
import { MoveBody } from '@/lib/plan/schemas'
import { parseBody } from '@/lib/core/schemas'
import { ops } from '@/lib/plan/openapi'

export const dynamic = 'force-dynamic'

export const PUT = endpoint(ops.setIssueSource, async (account, request, ctx: RouteContext<'/api/plan/issues/[number]/source'>) => {
  const body = await parseBody(request, MoveBody)
  const number = intParam((await ctx.params).number, 'Issue')
  return Response.json(await setIssueSource(getDb(), number, body.source, account))
})
