'use client'

import Link from 'next/link'
import { usePathname } from 'next/navigation'

import styles from '@/styles/NavLink.module.scss'

/** Link to an section from the app bar, marked current on that section's pages. */
export default function NavLink({
  href,
  children,
}: React.PropsWithChildren<{ href: string }>) {
  const current = usePathname().startsWith(href)
  return (
    <Link
      href={href}
      className={styles.link}
      aria-current={current ? 'page' : undefined}
    >
      {children}
    </Link>
  )
}
