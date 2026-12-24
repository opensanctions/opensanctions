import Link from 'next/link'

import styles from '@/styles/SideNav.module.scss'

export interface SideNavItem {
  href: string
  label: string
  count?: string
  current?: boolean
}

/** List a screen's views (queues, filters, saved views) in a left column, with counts. */
export default function SideNav({ title, items }: { title: string; items: SideNavItem[] }) {
  return (
    <nav className={styles.sidenav} aria-label={title}>
      <div className="px-2 py-1 small fw-semibold text-body-secondary">{title}</div>
      {items.map((item) => (
        <Link key={item.href} href={item.href} aria-current={item.current ? 'page' : undefined}>
          {item.label}
          {item.count && <span className={styles.count}>{item.count}</span>}
        </Link>
      ))}
    </nav>
  )
}
