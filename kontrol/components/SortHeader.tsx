import Link from 'next/link'
import { ChevronDown, ChevronExpand, ChevronUp } from 'react-bootstrap-icons'

/**
 * Head a table column that the list can be sorted by.
 *
 * The header links to the list in the column's next order, and its chevron shows
 * the direction the list is in now; without one, the list is in another order.
 */
export default function SortHeader({
  href,
  direction,
  className,
  children,
}: React.PropsWithChildren<{ href: string; direction?: 'asc' | 'desc'; className?: string }>) {
  const Icon = direction === undefined ? ChevronExpand : direction === 'asc' ? ChevronUp : ChevronDown
  return (
    <th className={className} aria-sort={direction && (direction === 'asc' ? 'ascending' : 'descending')}>
      <Link href={href} className="link-body-emphasis text-decoration-none d-inline-flex align-items-center gap-1">
        {children}
        <Icon aria-hidden className={direction ? undefined : 'opacity-50'} />
      </Link>
    </th>
  )
}
