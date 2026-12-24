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
      // A link clicked with the mouse gives focus up, or the next key pressed on the page draws its ring.
      onClick={(event) => {
        if (event.detail > 0) event.currentTarget.blur()
      }}
    >
      {children}
    </Link>
  )
}
