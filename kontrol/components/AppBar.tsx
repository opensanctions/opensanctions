'use client'

import Form from 'next/form'
import Link from 'next/link'
import { usePathname } from 'next/navigation'

import SyncButton from './SyncButton'
import styles from '@/styles/AppBar.module.scss'



/** Render the 40px top bar with the mark, the tool name, the top-level nav, sync, source search and the user. */
export default function AppBar({
  email,
  lastSync,
  unlinked,
}: {
  email: string
  lastSync: string | null
  unlinked: number
}) {
  const pathname = usePathname()
  const nav = [
    { href: '/plan/sources', label: 'Sources', current: pathname.startsWith('/plan/sources') },
    { href: '/plan/unlinked', label: 'Unlinked datasets', count: unlinked, current: pathname === '/plan/unlinked' },
    { href: '/plan/delivered', label: 'Delivered requests', current: pathname === '/plan/delivered' },
    { href: '/plan/customers', label: 'Customers', current: pathname.startsWith('/plan/customers') },
  ]
  return (
    <header className={styles.bar}>
      <Link href="/" className={styles.brand}>
        <img src="https://assets.opensanctions.org/images/nura/logo-icon-color.svg" alt="" />
        kontrol
      </Link>
      <nav className={styles.nav}>
        {nav.map(({ href, label, count, current }) => (
          <Link key={href} href={href} aria-current={current ? 'page' : undefined}>
            {label}
            {count !== undefined && count > 0 && <span className={styles.counter}>{count.toLocaleString('en-US')}</span>}
          </Link>
        ))}
      </nav>
      <div className={styles.end}>
        <SyncButton lastSync={lastSync} />
        <Form action="/plan/sources" role="search">
          <input
            className="form-control form-control-sm"
            type="search"
            name="q"
            placeholder="Find a source"
            aria-label="Find a source"
          />
        </Form>
        <Link href="/account" className={styles.avatar} title={email} aria-label="Account">
          {email.charAt(0).toUpperCase()}
        </Link>
      </div>
    </header>
  )
}
