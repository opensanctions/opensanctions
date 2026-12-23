import { endpoint } from '@/lib/core/api'
import { getZavodDb } from '@/lib/core/zavod'
import { ops } from '@/lib/reviews/openapi'
import { reviewDatasets } from '@/lib/reviews/read'

export const dynamic = 'force-dynamic'

export const GET = endpoint(ops.listReviewDatasets, async () => {
  return Response.json(await reviewDatasets(await getZavodDb('review', 'review_entity')))
})
