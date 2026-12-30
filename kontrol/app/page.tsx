import { redirect } from 'next/navigation'

import { currentAccount } from '@/lib/core/auth'
import { can } from '@/lib/core/authz'

// Where each area opens, in the order an account that reads several is sent to.
const HOMES = [
  { resource: 'plan', href: '/plan/sources' },
  { resource: 'review', href: '/reviews' },
  { resource: 'position', href: '/positions' },
  { resource: 'resolver', href: '/resolver' },
] as const

export default async function HomePage() {
  const account = await currentAccount()
  const home = HOMES.find(({ resource }) => account && can(account, `${resource}:read`))
  redirect(home?.href ?? '/account')
}
