import { endpoint } from '@/lib/core/api'
import { parseBody } from '@/lib/core/schemas'
import { getZavodDb } from '@/lib/core/zavod'
import { ops } from '@/lib/reviews/openapi'
import { getReview } from '@/lib/reviews/read'
import { ReviewChanges } from '@/lib/reviews/schemas'
import { updateReview } from '@/lib/reviews/write'

export const dynamic = 'force-dynamic'

type Ctx = RouteContext<'/api/reviews/datasets/[dataset]/reviews/[key]'>

export const GET = endpoint(ops.getReview, async (_account, _request, ctx: Ctx) => {
  const { dataset, key } = await ctx.params
  return Response.json(await getReview(await getZavodDb('review', 'review_entity'), dataset, key))
})

export const PATCH = endpoint(ops.updateReview, async (account, request, ctx: Ctx) => {
  const { dataset, key } = await ctx.params
  const body = await parseBody(request, ReviewChanges)
  return Response.json(await updateReview(await getZavodDb('review', 'review_entity'), dataset, key, body, account))
})
