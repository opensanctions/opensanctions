import Link from 'next/link'

import { formatCount } from '@/lib/core/format'
import styles from '@/styles/Pager.module.scss'

function Step({ href, label }: { href: string | null; label: string }) {
  if (href === null) {
    return (
      <span className="btn btn-outline-secondary btn-sm disabled">{label}</span>
    )
  }
  return (
    <Link href={href} className="btn btn-outline-secondary btn-sm">
      {label}
    </Link>
  )
}

/**
 * Close a paged table with the range it shows and links to the pages either side.
 *
 * `hrefFor` builds the view at another offset, so paging keeps every filter.
 */
export default function Pager({
  offset,
  limit,
  total,
  hrefFor,
}: {
  offset: number
  limit: number
  total: number
  hrefFor: (offset: number) => string
}) {
  const last = Math.min(offset + limit, total)
  const range =
    total > 0 && offset < total
      ? `${formatCount(offset + 1)}–${formatCount(last)} of ${formatCount(total)}`
      : `0 of ${formatCount(total)}`
  return (
    <div className={styles.foot}>
      <span className={styles.range}>{range}</span>
      <div className="btn-group">
        <Step
          href={offset > 0 ? hrefFor(Math.max(offset - limit, 0)) : null}
          label="Previous"
        />
        <Step
          href={offset + limit < total ? hrefFor(offset + limit) : null}
          label="Next"
        />
      </div>
    </div>
  )
}
