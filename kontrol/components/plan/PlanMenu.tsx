'use client'

import Link from 'next/link'
import { usePathname } from 'next/navigation'
import { Badge, Dropdown, DropdownItem, DropdownMenu, DropdownToggle } from 'react-bootstrap'

import { formatCount } from '@/lib/core/format'
import menu from '@/styles/Menu.module.scss'
import navStyles from '@/styles/NavLink.module.scss'

const SCREENS = [
  { href: '/plan/sources', label: 'Sources' },
  { href: '/plan/customers', label: 'Customers' },
  { href: '/plan/unlinked', label: 'Linking queue' },
  { href: '/plan/delivered', label: 'Delivered requests' },
]

/** Open any planning screen from the app bar, marked current on planning's pages. */
export default function PlanMenu({ unlinked }: { unlinked: number }) {
  const pathname = usePathname()
  return (
    <Dropdown>
      <DropdownToggle
        as="button"
        type="button"
        className={`${navStyles.link} ${navStyles.toggle}`}
        aria-current={pathname.startsWith('/plan/') ? 'page' : undefined}
      >
        Planning
      </DropdownToggle>
      <DropdownMenu className={menu.menu}>
        {SCREENS.map((screen) => (
          <DropdownItem
            key={screen.href}
            as={Link}
            href={screen.href}
            active={pathname.startsWith(screen.href)}
            className={menu.item}
          >
            <span className={menu.label}>{screen.label}</span>
            {screen.href === '/plan/unlinked' && unlinked > 0 && (
              <Badge pill bg="body-secondary" className="font-monospace">
                {formatCount(unlinked)}
              </Badge>
            )}
          </DropdownItem>
        ))}
      </DropdownMenu>
    </Dropdown>
  )
}
