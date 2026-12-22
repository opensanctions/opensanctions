import { endpoint } from '@/lib/api'
import { getDb } from '@/lib/db'
import { createSource } from '@/lib/links'
import { NameBody, SourceListQuery, parseBody, parseQuery } from '@/lib/schemas'
import { listSources } from '@/lib/sources'

export const dynamic = 'force-dynamic'

export const GET = endpoint(async (_user, request) => {
  const query = parseQuery(request.nextUrl.searchParams, SourceListQuery)
  const { rows, total } = await listSources(getDb(), query)
  return Response.json({ total, limit: query.limit, offset: query.offset, sources: rows })
})

export const POST = endpoint(async (user, request) => {
  const body = await parseBody(request, NameBody)
  return Response.json(await createSource(getDb(), body.name, user), { status: 201 })
})
