import { endpoint } from '@/lib/core/api'
import { parseQuery } from '@/lib/core/schemas'
import { getZavodDb } from '@/lib/core/zavod'
import { ops } from '@/lib/reviews/openapi'
import { listReviews } from '@/lib/reviews/read'
import { ReviewListQuery } from '@/lib/reviews/schemas'

export const dynamic = 'force-dynamic'

type Ctx = RouteContext<'/api/reviews/datasets/[dataset]/reviews'>

export const GET = endpoint(ops.listReviews, async (_account, request, ctx: Ctx) => {
  const query = parseQuery(request.nextUrl.searchParams, ReviewListQuery)
  const page = await listReviews(await getZavodDb('review', 'review_entity'), (await ctx.params).dataset, query)
  return Response.json({ total: page.total, limit: query.limit, offset: query.offset, reviews: page.reviews })
})
