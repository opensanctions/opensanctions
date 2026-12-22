import type { Metadata } from 'next'

import AppShell from '@/components/AppShell'
import { currentAccount } from '@/lib/core/auth'
import { getDb } from '@/lib/core/db'
import { formatTime } from '@/lib/core/format'
import { lastSync, unlinkedCount } from '@/lib/plan/sources'

import '@/styles/globals.scss'

export const metadata: Metadata = {
  title: 'kontrol',
  icons: { icon: 'https://assets.opensanctions.org/images/nura/favicon-32.png' },
}

export default async function RootLayout({ children }: Readonly<{ children: React.ReactNode }>) {
  const account = await currentAccount()
  const [synced, unlinked] = account ? await Promise.all([lastSync(getDb()), unlinkedCount(getDb())]) : [null, 0]
  return (
    <html lang="en">
      <body>
        {account ? (
          <AppShell name={account.name} lastSync={synced && formatTime(synced)} unlinked={unlinked}>
            {children}
          </AppShell>
        ) : (
          <main className="p-4">Not signed in. Open kontrol through the OpenSanctions sign-in.</main>
        )}
      </body>
    </html>
  )
}
