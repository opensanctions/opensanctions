import { endpoint, intParam } from '@/lib/api'
import { getDb } from '@/lib/db'
import { moveIssue } from '@/lib/links'
import { MoveBody, parseBody } from '@/lib/schemas'

export const dynamic = 'force-dynamic'

export const PUT = endpoint(async (user, request, ctx: RouteContext<'/api/issues/[number]/source'>) => {
  const body = await parseBody(request, MoveBody)
  const number = intParam((await ctx.params).number, 'Issue')
  return Response.json(await moveIssue(getDb(), number, body.source, user))
})
