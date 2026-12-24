import Link from 'next/link'

import { formatCount } from '@/lib/core/format'
import type { ENTITY_TABS } from '@/lib/resolver/schemas'
import styles from '@/styles/resolver/Resolver.module.scss'

type Tab = (typeof ENTITY_TABS)[number]

const LABELS: Record<Tab, string> = { cluster: 'Cluster', not: 'Not the same', history: 'History' }

/** Switch an entity's page between its views; each tab is a link, so the view is in the URL. */
export default function EntityTabs({
  selected,
  counts,
  hrefFor,
}: {
  selected: Tab
  counts: Record<Tab, number>
  hrefFor: (tab: Tab) => string
}) {
  return (
    <nav className={`nav nav-underline ${styles.tabs}`} aria-label="Views of this entity">
      {(Object.keys(LABELS) as Tab[]).map((tab) => (
        <Link
          key={tab}
          href={hrefFor(tab)}
          className={`nav-link ${tab === selected ? 'active' : ''}`}
          aria-current={tab === selected ? 'page' : undefined}
        >
          {LABELS[tab]} <span className="font-monospace text-body-tertiary">{formatCount(counts[tab])}</span>
        </Link>
      ))}
    </nav>
  )
}
