'use client'

import Link from 'next/link'
import { useId, useState } from 'react'
import { Dropdown, DropdownItem, DropdownItemText, DropdownMenu, DropdownToggle } from 'react-bootstrap'
import { Plus } from 'react-bootstrap-icons'

import SearchInput from '@/components/SearchInput'
import { formatCount } from '@/lib/core/format'
import styles from '@/styles/FilterMenu.module.scss'
import menu from '@/styles/Menu.module.scss'

/** A territory the list can be narrowed to: the list as it is with that territory set. */
export type TerritoryOption = { code: string; name: string; count: number; href: string }

/**
 * Offer a list's territory filter from a chip that narrows the territories as the user types.
 *
 * Territories are too many for a `FilterMenu`, so the menu starts with a box that
 * matches a code's start or any part of a name.
 */
export default function TerritoryFilterMenu({ options }: { options: TerritoryOption[] }) {
  const [query, setQuery] = useState('')
  const inputId = useId()
  const needle = query.trim().toLowerCase()
  const hits = options.filter((t) => !needle || t.code.startsWith(needle) || t.name.toLowerCase().includes(needle))
  return (
    <Dropdown
      autoClose="outside"
      onToggle={(show) => {
        if (!show) return
        setQuery('')
        requestAnimationFrame(() => document.getElementById(inputId)?.focus())
      }}
    >
      <DropdownToggle as="button" type="button" className={styles.chip}>
        <Plus aria-hidden="true" />
        Territory
      </DropdownToggle>
      <DropdownMenu className={menu.menu}>
        <div className="px-2 pb-2">
          <SearchInput
            id={inputId}
            label="Filter territories"
            placeholder="Type a code or name"
            value={query}
            onChange={setQuery}
          />
        </div>
        {hits.length === 0 && (
          <DropdownItemText className="small text-body-secondary">No territory matches.</DropdownItemText>
        )}
        {hits.map((t) => (
          <DropdownItem key={t.code} as={Link} href={t.href} className={menu.item}>
            <span className={menu.code}>{t.code}</span>
            <span className={menu.label}>{t.name}</span>
            <span className="small text-body-tertiary">{formatCount(t.count)}</span>
          </DropdownItem>
        ))}
      </DropdownMenu>
    </Dropdown>
  )
}
