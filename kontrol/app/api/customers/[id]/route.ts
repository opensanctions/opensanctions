import { endpoint } from '@/lib/api'
import { getDb } from '@/lib/db'
import { NotFoundError } from '@/lib/errors'
import { getCustomer } from '@/lib/signals'

export const dynamic = 'force-dynamic'

export const GET = endpoint(async (_user, _request, ctx: RouteContext<'/api/customers/[id]'>) => {
  const { id } = await ctx.params
  const customer = /^\d+$/.test(id) ? await getCustomer(getDb(), id) : null
  if (!customer) throw new NotFoundError('Customer not found')
  return Response.json(customer)
})
