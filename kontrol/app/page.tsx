import { redirect } from 'next/navigation'

import { currentAccount } from '@/lib/core/auth'
import { can } from '@/lib/core/authz'

export default async function HomePage() {
  const account = await currentAccount()
  redirect(account && can(account, 'plan:read') ? '/plan/sources' : '/account')
}
