import type { Metadata } from 'next'

import AppShell from '@/components/AppShell'
import FontPreload from '@/components/FontPreload'
import { currentAccount } from '@/lib/core/auth'

import '@/styles/globals.scss'

export const metadata: Metadata = {
  title: 'kontrol',
  icons: { icon: 'https://assets.opensanctions.org/images/nura/favicon-32.png' },
}

export default async function RootLayout({ children }: Readonly<{ children: React.ReactNode }>) {
  const account = await currentAccount()
  return (
    <html lang="en">
      <head>
        <FontPreload />
      </head>
      <body>
        {account ? (
          <AppShell name={account.name}>
            {children}
          </AppShell>
        ) : (
          <main className="p-4">Not signed in. Open kontrol through the OpenSanctions sign-in.</main>
        )}
      </body>
    </html>
  )
}
