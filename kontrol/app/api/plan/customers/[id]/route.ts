import { endpoint } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'
import { NotFoundError } from '@/lib/core/errors'
import { getCustomer } from '@/lib/plan/signals'

export const dynamic = 'force-dynamic'

export const GET = endpoint('plan:read', async (_user, _request, ctx: RouteContext<'/api/plan/customers/[id]'>) => {
  const { id } = await ctx.params
  const customer = /^\d+$/.test(id) ? await getCustomer(getDb(), id) : null
  if (!customer) throw new NotFoundError('Customer not found')
  return Response.json(customer)
})
