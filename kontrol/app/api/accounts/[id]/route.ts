import { getAccount, updateAccount } from '@/lib/core/accounts'
import { endpoint, intParam } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'
import { AccountChangesBody, parseBody } from '@/lib/core/schemas'

export const dynamic = 'force-dynamic'

export const GET = endpoint('account:read', async (_account, _request, ctx: RouteContext<'/api/accounts/[id]'>) => {
  return Response.json(await getAccount(getDb(), intParam((await ctx.params).id, 'Account')))
})

export const PATCH = endpoint('account:write', async (_account, request, ctx: RouteContext<'/api/accounts/[id]'>) => {
  const body = await parseBody(request, AccountChangesBody)
  return Response.json(await updateAccount(getDb(), intParam((await ctx.params).id, 'Account'), body))
})
