import type { Metadata } from 'next'

import AppShell from '@/components/AppShell'
import FontPreload from '@/components/FontPreload'
import { signedIn } from '@/lib/core/auth'
import { can } from '@/lib/core/authz'

import '@/styles/globals.scss'

export const metadata: Metadata = {
  title: 'kontrol',
  icons: { icon: 'https://assets.opensanctions.org/images/nura/favicon-32.png' },
}

export default async function RootLayout({ children }: Readonly<{ children: React.ReactNode }>) {
  const account = await signedIn()
  return (
    <html lang="en">
      <head>
        <FontPreload />
      </head>
      <body>
        {account?.disabled ? (
          <main className="p-4">Your account {account.name} is disabled. Ask a kontrol admin to enable it.</main>
        ) : account ? (
          <AppShell
            name={account.name}
            plan={can(account, 'plan:read')}
            reviews={can(account, 'review:read')}
            positions={can(account, 'position:read')}
            resolver={can(account, 'resolver:read')}
            accounts={can(account, 'account:read')}
          >
            {children}
          </AppShell>
        ) : (
          <main className="p-4">Not signed in. Open kontrol through the OpenSanctions sign-in.</main>
        )}
      </body>
    </html>
  )
}
