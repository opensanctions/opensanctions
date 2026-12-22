import { createJob, listAccounts } from '@/lib/core/accounts'
import { endpoint } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'
import { NewJobBody, parseBody } from '@/lib/core/schemas'

export const dynamic = 'force-dynamic'

export const GET = endpoint('account:read', async () => Response.json(await listAccounts(getDb())))

export const POST = endpoint('account:write', async (_account, request) => {
  const body = await parseBody(request, NewJobBody)
  return Response.json(await createJob(getDb(), body), { status: 201 })
})
