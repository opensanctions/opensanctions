import Link from 'next/link'
import { Fragment } from 'react'

import styles from '@/styles/Toolbar.module.scss'

/**
 * Head an view with its title, an optional count or id, and the view's actions.
 *
 * Use one per view, directly above the list or form it describes. `parents` are the
 * views above this one, outermost first, and read as a breadcrumb.
 */
export default function Toolbar({
  title,
  parents = [],
  meta,
  children,
}: React.PropsWithChildren<{
  title: string
  parents?: { href: string; label: string }[]
  meta?: React.ReactNode
}>) {
  return (
    <div className={styles.toolbar}>
      {parents.map((parent) => (
        <Fragment key={parent.href + parent.label}>
          <Link href={parent.href} className="link-secondary">
            {parent.label}
          </Link>
          <span className="text-body-secondary" aria-hidden="true">
            /
          </span>
        </Fragment>
      ))}
      <h1 className="h3 m-0">{title}</h1>
      {meta && <span className="font-monospace text-body-tertiary">{meta}</span>}
      {children && <div className="ms-auto d-flex align-items-center gap-2">{children}</div>}
    </div>
  )
}
