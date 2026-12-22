import { endpoint, intParam } from '@/lib/api'
import { getDb } from '@/lib/db'
import { getIssue } from '@/lib/links'

export const dynamic = 'force-dynamic'

export const GET = endpoint(async (_user, _request, ctx: RouteContext<'/api/issues/[number]'>) => {
  const number = intParam((await ctx.params).number, 'Issue')
  return Response.json(await getIssue(getDb(), number))
})
