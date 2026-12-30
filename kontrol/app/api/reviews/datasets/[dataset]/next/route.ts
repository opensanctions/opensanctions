import { endpoint } from '@/lib/core/api'
import { parseQuery } from '@/lib/core/schemas'
import { getZavodDb } from '@/lib/core/zavod'
import { ops } from '@/lib/reviews/openapi'
import { getNextReview } from '@/lib/reviews/read'
import { NextReviewQuery } from '@/lib/reviews/schemas'

export const dynamic = 'force-dynamic'

type Ctx = RouteContext<'/api/reviews/datasets/[dataset]/next'>

export const GET = endpoint(ops.getNextReview, async (account, request, ctx: Ctx) => {
  const { after } = parseQuery(request.nextUrl.searchParams, NextReviewQuery)
  return Response.json({ key: await getNextReview(await getZavodDb('review', 'review_entity'), (await ctx.params).dataset, after, account) })
})
