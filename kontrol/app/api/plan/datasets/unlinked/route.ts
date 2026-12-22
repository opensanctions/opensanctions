import { endpoint } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'
import { UnlinkedQuery } from '@/lib/plan/schemas'
import { parseQuery } from '@/lib/core/schemas'
import { listUnlinkedDatasets } from '@/lib/plan/sources'
import { ops } from '@/lib/plan/openapi'

export const dynamic = 'force-dynamic'

export const GET = endpoint(ops.listUnlinkedDatasets, async (_account, request) => {
  const query = parseQuery(request.nextUrl.searchParams, UnlinkedQuery)
  const { rows, total } = await listUnlinkedDatasets(getDb(), query)
  return Response.json({ total, limit: query.limit, offset: query.offset, datasets: rows })
})
