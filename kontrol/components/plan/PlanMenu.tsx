'use client'

import Link from 'next/link'
import { usePathname } from 'next/navigation'
import { Badge, Dropdown, DropdownItem, DropdownMenu, DropdownToggle } from 'react-bootstrap'

import { formatCount } from '@/lib/core/format'
import menu from '@/styles/Menu.module.scss'
import navStyles from '@/styles/NavLink.module.scss'

interface Entry {
  href: string
  label: string
  /** The screen its menu opens, and how many things wait there. */
  more: { href: string; label: string; count?: number }
}

/** One planning entry of the app bar: a link to its list, and a menu beside it for the screen that goes with it. */
function PlanEntry({ href, label, more }: Entry) {
  const pathname = usePathname()
  const current = pathname.startsWith(href) || pathname.startsWith(more.href)
  return (
    <Dropdown className={navStyles.split}>
      <Link href={href} className={navStyles.link} aria-current={current ? 'page' : undefined}>
        {label}
      </Link>
      <DropdownToggle
        split
        as="button"
        type="button"
        className={`${navStyles.link} ${navStyles.toggle}`}
        aria-label={`More of ${label}`}
        aria-current={current ? 'page' : undefined}
      />
      <DropdownMenu className={menu.menu}>
        <DropdownItem as={Link} href={more.href} active={pathname.startsWith(more.href)} className={menu.item}>
          <span className={menu.label}>{more.label}</span>
          {more.count !== undefined && more.count > 0 && (
            <Badge pill bg="body-secondary" className="font-monospace">
              {formatCount(more.count)}
            </Badge>
          )}
        </DropdownItem>
      </DropdownMenu>
    </Dropdown>
  )
}

/** Open planning's screens from the app bar: Source planning with its linking queue, Customers with what was delivered to them. */
export default function PlanMenu({ unlinked }: { unlinked: number }) {
  return (
    <>
      <PlanEntry href="/plan/sources" label="Source planning" more={{ href: '/plan/unlinked', label: 'Linking queue', count: unlinked }} />
      <PlanEntry href="/plan/customers" label="Customers" more={{ href: '/plan/delivered', label: 'Delivered requests' }} />
    </>
  )
}
