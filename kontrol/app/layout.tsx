import type { Metadata } from 'next'

import AppShell from '@/components/AppShell'
import { currentUser } from '@/lib/auth'
import { getDb } from '@/lib/db'
import { formatTime } from '@/lib/format'
import { lastSync, unlinkedCount } from '@/lib/sources'

import '@/styles/globals.scss'

export const metadata: Metadata = {
  title: 'kontrol',
  icons: { icon: 'https://assets.opensanctions.org/images/nura/favicon-32.png' },
}

export default async function RootLayout({ children }: Readonly<{ children: React.ReactNode }>) {
  const user = await currentUser()
  const [synced, unlinked] = user ? await Promise.all([lastSync(getDb()), unlinkedCount(getDb())]) : [null, 0]
  return (
    <html lang="en">
      <body>
        {user ? (
          <AppShell email={user.email} lastSync={synced && formatTime(synced)} unlinked={unlinked}>
            {children}
          </AppShell>
        ) : (
          <main className="p-4">Not signed in. Open kontrol through the OpenSanctions sign-in.</main>
        )}
      </body>
    </html>
  )
}
