'use client'

import Link from 'next/link'
import Dropdown from 'react-bootstrap/Dropdown'

import Icon from './Icon'
import type { SourceStatus } from '@/lib/core/db'
import styles from '@/styles/Sources.module.scss'

type StatusFilterProps = {
  options: { name: SourceStatus; count: number; href: string }[]
  pills: { name: SourceStatus; href: string }[]
  clearHref?: string
}

/** Filter a list by source status: a chip menu adds statuses, pills remove them; every change is a link. */
export default function StatusFilter({ options, pills, clearHref }: StatusFilterProps) {
  return (
    <>
      <Dropdown>
        <Dropdown.Toggle bsPrefix={styles.chip}>
          <Icon name="plus" className={styles.chipIcon} />
          Status
        </Dropdown.Toggle>
        <Dropdown.Menu className={styles.menu}>
          {options.map((o) => (
            <Dropdown.Item key={o.name} as={Link} href={o.href} className={styles.menuItem}>
              <span className={`status-${o.name}`}>{o.name}</span>
              <span className={styles.menuCount}>{o.count.toLocaleString('en-US')}</span>
            </Dropdown.Item>
          ))}
        </Dropdown.Menu>
      </Dropdown>
      {pills.map((p) => (
        <span key={p.name} className={styles.pill}>
          Status: <strong>{p.name}</strong>
          <Link href={p.href} aria-label={`Remove filter ${p.name}`} title="Remove filter">
            <Icon name="x" className={styles.pillIcon} />
          </Link>
        </span>
      ))}
      {clearHref && (
        <Link className="btn btn-link btn-sm" href={clearHref}>
          Clear filters
        </Link>
      )}
    </>
  )
}
