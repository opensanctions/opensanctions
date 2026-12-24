'use client'

import Link from 'next/link'
import { Dropdown, DropdownItem, DropdownMenu, DropdownToggle } from 'react-bootstrap'
import { Plus } from 'react-bootstrap-icons'

import { formatCount } from '@/lib/core/format'
import styles from '@/styles/FilterMenu.module.scss'
import menu from '@/styles/Menu.module.scss'

/** One choice in a filter menu: the list as it is with that choice made. */
export type FilterOption = {
  label: string
  /** Classes for the label, for a value that has a colour of its own, such as a status. */
  className?: string
  code?: string
  /** How many rows the choice leaves, shown at the row's end. */
  count?: number
  href: string
}

/**
 * Offer the values of one filter from a chip in a list's filter row.
 *
 * Each option is a link to the list with that value set, so the choice lands in the
 * URL like every other filter.
 */
export default function FilterMenu({ label, options }: { label: string; options: FilterOption[] }) {
  return (
    <Dropdown>
      <DropdownToggle as="button" type="button" className={styles.chip}>
        <Plus aria-hidden="true" />
        {label}
      </DropdownToggle>
      <DropdownMenu className={menu.menu}>
        {options.map((option) => (
          <DropdownItem key={option.href} as={Link} href={option.href} className={menu.item}>
            {option.code && <span className={menu.code}>{option.code}</span>}
            <span className={`${menu.label} ${option.className ?? ''}`}>{option.label}</span>
            {option.count !== undefined && (
              <span className="small text-body-tertiary">{formatCount(option.count)}</span>
            )}
          </DropdownItem>
        ))}
      </DropdownMenu>
    </Dropdown>
  )
}
